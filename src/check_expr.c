/*-------------------------------------------------------------------------
 *
 * check_expr.c
 *
 *			  routines for enforce plans for every expr/query and
 *			  related checks over these plans.
 *
 * by Pavel Stehule 2013-2026
 *
 *-------------------------------------------------------------------------
 */

#include "plpgsql_check.h"

#include "access/tupconvert.h"
#include "catalog/namespace.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "executor/spi_priv.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/clauses.h"
#include "optimizer/optimizer.h"
#include "parser/parse_node.h"
#include "nodes/nodeFuncs.h"
#include "parser/parse_coerce.h"
#include "utils/builtins.h"
#include "tcop/utility.h"
#include "utils/lsyscache.h"


#include "nodes/print.h"

static void collect_volatility(PLpgSQL_checkstate *cstate, Query *query);
static Query *ExprGetQuery(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, CachedPlanSource *plansource);
static bool check_pure_expr(PLpgSQL_checkstate *cstate, Query *query, char *query_str);

static CachedPlan *get_cached_plan(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, bool *has_result_desc);
static void plan_checks(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str);
static void prohibit_write_plan(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str);
static void prohibit_transaction_stmt(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str);
static void check_fishy_qual(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str);

static Const *expr_get_const(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr);
static bool is_const_null_expr(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr);
static void force_plan_checks(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr);
static bool is_pure_expr(PLpgSQL_checkstate *cstate, Query *query, char *query_str);

static int	RowGetValidFields(PLpgSQL_row *row);
static int	TupleDescNVatts(TupleDesc tupdesc);

static PreParseColumnRefHook p_pre_columnref_hook = NULL;
static PostParseColumnRefHook p_post_columnref_hook = NULL;
static ParseParamRefHook p_paramref_hook = NULL;

/*
 * Following routines wraps plpgsql sql parser's hooks. These wrappers
 * are used for identification of not used variables. Identification based
 * on plan postprocessing can raise false alarms when plan is not created
 * due some errors.
 */
static void
parserhook_wrapper_update_used_variables(ParseState *pstate, Node *node)
{
	if (node && IsA(node, Param))
	{
		Param	   *p = (Param *) node;

		if (p->paramkind == PARAM_EXTERN)
		{
			PLpgSQL_checkstate *cstate;
			PLpgSQL_expr *expr;
			int			dno = p->paramid - 1;

			expr = (PLpgSQL_expr *) pstate->p_ref_hook_state;

			Assert(expr);

			cstate = expr->func->cur_estate->plugin_info;

			if (!cstate || cstate->ci_magic != CI_MAGIC)
				return;

			if (bms_is_member(dno, expr->paramnos))
			{
				/*
				 * PostgreSQL 14 and higher uses SQL parser for parsing left
				 * side of assign statement too. We should to eliminate it
				 * from used_variables (read) if we want to get warning NEVER
				 * READ.
				 */
				if (dno != expr->target_param)
				{
					MemoryContext oldcxt = MemoryContextSwitchTo(cstate->check_cxt);

					cstate->used_variables = bms_add_member(cstate->used_variables, dno);
					MemoryContextSwitchTo(oldcxt);
				}
			}
		}
	}
}

static Node *
pre_column_ref(ParseState *pstate, ColumnRef *cref)
{
	Node	   *result;

	result = p_pre_columnref_hook(pstate, cref);
	parserhook_wrapper_update_used_variables(pstate, result);

	return result;
}

static Node *
post_column_ref(ParseState *pstate, ColumnRef *cref, Node *var)
{
	Node	   *result;

	result = p_post_columnref_hook(pstate, cref, var);
	parserhook_wrapper_update_used_variables(pstate, result);

	return result;
}

static Node *
param_ref(ParseState *pstate, ParamRef *pref)
{
	Node	   *result;

	result = p_paramref_hook(pstate, pref);
	parserhook_wrapper_update_used_variables(pstate, result);

	return result;
}

static void
plpgsql_parser_setup_wrapper(struct ParseState *pstate, PLpgSQL_expr *expr)
{
	plpgsql_check__parser_setup_p(pstate, expr);

	/*
	 * save previous hooks.
	 *
	 * The prepare_plan routine can be called recursively in passive mode. the
	 * planner can try to execute any immutable functions with constant
	 * parameters. Then saving old hooks to global variables is not 100%
	 * correct, but the addresses should be same always.
	 */
	p_pre_columnref_hook = pstate->p_pre_columnref_hook;
	p_post_columnref_hook = pstate->p_post_columnref_hook;
	p_paramref_hook = pstate->p_paramref_hook;

	/* set new hooks */
	pstate->p_pre_columnref_hook = pre_column_ref;
	pstate->p_post_columnref_hook = post_column_ref;
	pstate->p_paramref_hook = param_ref;
}

static void
_prepare_plan(PLpgSQL_checkstate *cstate,
			  PLpgSQL_expr *expr,
			  int cursorOptions,
			  ParserSetupHook parser_setup,
			  void *arg)
{
	SPIPlanPtr	plan;

	if (expr->plan == NULL)
	{
		MemoryContext old_cxt;
		void	   *old_plugin_info;
		SPIPrepareOptions options;

		memset(&options, 0, sizeof(options));
		options.parserSetup = parser_setup ?
			parser_setup : (ParserSetupHook) plpgsql_parser_setup_wrapper;
		options.parserSetupArg = arg ? arg : (void *) expr;
		options.parseMode = expr->parseMode;
		options.cursorOptions = cursorOptions;

		/*
		 * The grammar can't conveniently set expr->func while building the
		 * parse tree, so make sure it's set before parser hooks need it.
		 */
		expr->func = cstate->estate->func;
		old_plugin_info = expr->func->cur_estate->plugin_info;
		expr->func->cur_estate->plugin_info = cstate;

		PG_TRY();
		{
			/*
			 * Generate and save the plan
			 */
			plan = SPI_prepare_extended(expr->query, &options);
			expr->func->cur_estate->plugin_info = old_plugin_info;
		}
		PG_CATCH();
		{
			expr->func->cur_estate->plugin_info = old_plugin_info;
			PG_RE_THROW();
		}
		PG_END_TRY();

		if (plan == NULL)
		{
			/* Some SPI errors deserve specific error messages */
			switch (SPI_result)
			{
				case SPI_ERROR_COPY:
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("cannot COPY to/from client in PL/pgSQL")));
					break;

				case SPI_ERROR_TRANSACTION:
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("cannot begin/end transactions in PL/pgSQL"),
							 errhint("Use a BEGIN block with an EXCEPTION clause instead.")));
					break;

				default:
					elog(ERROR, "SPI_prepare_extended failed for \"%s\": %s",
						 expr->query, SPI_result_code_string(SPI_result));
			}
		}

		/*
		 * Save prepared plan to plpgsql_check state context. It will be
		 * released on end of check, and it should be valid to this time.
		 */
		old_cxt = MemoryContextSwitchTo(cstate->check_cxt);
		expr->plan = SPI_saveplan(plan);

		/* This plan should be released later */
		cstate->exprs = lappend(cstate->exprs, expr);

		MemoryContextSwitchTo(old_cxt);

		SPI_freeplan(plan);
	}
}

typedef struct detect_unqualified_identifiers_walker_context
{
	PLpgSQL_checkstate *cstate;
	PLpgSQL_expr *expr;
	List	   *ctenames;		/* names of CTEs visible in the current scope */
	List	   *targets;		/* target relations (RangeVar) of DML
								 * statements */
} detect_unqualified_identifiers_walker_context;

/*
 * Returns WITH clause of DML statement (raw parse tree) or NULL
 */
static WithClause *
get_with_clause(Node *node)
{
	switch (nodeTag(node))
	{
		case T_SelectStmt:
			return ((SelectStmt *) node)->withClause;
		case T_InsertStmt:
			return ((InsertStmt *) node)->withClause;
		case T_UpdateStmt:
			return ((UpdateStmt *) node)->withClause;
		case T_DeleteStmt:
			return ((DeleteStmt *) node)->withClause;

#if PG_VERSION_NUM >= 150000

		case T_MergeStmt:
			return ((MergeStmt *) node)->withClause;

#endif

		default:
			return NULL;
	}
}

/*
 * Returns target relation of DML statement (raw parse tree) or NULL
 */
static RangeVar *
get_target_relation(Node *node)
{
	switch (nodeTag(node))
	{
		case T_InsertStmt:
			return ((InsertStmt *) node)->relation;
		case T_UpdateStmt:
			return ((UpdateStmt *) node)->relation;
		case T_DeleteStmt:
			return ((DeleteStmt *) node)->relation;

#if PG_VERSION_NUM >= 150000

		case T_MergeStmt:
			return ((MergeStmt *) node)->relation;

#endif

		default:
			return NULL;
	}
}

/*
 * Returns true, when the unqualified relation name is a name of visible
 * CTE or a name of transition table (ephemeral named relation).
 */
static bool
is_cte_or_transition_table(detect_unqualified_identifiers_walker_context *context,
						   const char *relname)
{
	PLpgSQL_checkstate *cstate = context->cstate;
	ListCell   *lc;

	foreach(lc, context->ctenames)
	{
		if (strcmp((char *) lfirst(lc), relname) == 0)
			return true;
	}

	/* transition tables specified by oldtable and newtable options */
	if ((cstate->cinfo->oldtable && strcmp(cstate->cinfo->oldtable, relname) == 0) ||
		(cstate->cinfo->newtable && strcmp(cstate->cinfo->newtable, relname) == 0))
		return true;

	/* transition tables of executed trigger (passive mode) */
	if (cstate->estate && cstate->estate->trigdata &&
		cstate->estate->trigdata->tg_trigger)
	{
		Trigger    *trigger = cstate->estate->trigdata->tg_trigger;

		if ((trigger->tgoldtable && strcmp(trigger->tgoldtable, relname) == 0) ||
			(trigger->tgnewtable && strcmp(trigger->tgnewtable, relname) == 0))
			return true;
	}

	return false;
}

/*
 * Returns true, when the unqualified name used in the expression is
 * resolved to PL/pgSQL variable. When variable_conflict is use_column,
 * the name can be resolved to a column, and then we cannot to decide it
 * from raw parse tree. The expression of dynamic SQL has not a namespace.
 */
static bool
is_plpgsql_variable(PLpgSQL_expr *expr, const char *name)
{
	if (!expr->ns || !expr->func ||
		expr->func->resolve_option == PLPGSQL_RESOLVE_COLUMN)
		return false;

	return plpgsql_check__ns_lookup_p(expr->ns, false,
									  name, NULL, NULL, NULL) != NULL;
}

static bool
detect_unqualified_identifiers_walker(Node *node, void *context)
{
	detect_unqualified_identifiers_walker_context *_context = (detect_unqualified_identifiers_walker_context *) context;
	PLpgSQL_checkstate *cstate = _context->cstate;
	PLpgSQL_expr *expr = _context->expr;
	int			esw_level = cstate->cinfo->extra_security_warnings_level;
	WithClause *withClause;
	RangeVar   *target;

	if (node == NULL)
		return false;

	target = get_target_relation(node);
	if (target)
		_context->targets = lappend(_context->targets, target);

	withClause = get_with_clause(node);
	if (withClause)
	{
		int			nctenames = list_length(_context->ctenames);
		ListCell   *lc;

		/* the names of CTEs are visible in the whole statement */
		foreach(lc, withClause->ctes)
		{
			CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

			_context->ctenames = lappend(_context->ctenames, cte->ctename);
		}

		(void) raw_expression_tree_walker(node,
										  detect_unqualified_identifiers_walker,
										  context);

		_context->ctenames = list_truncate(_context->ctenames, nctenames);

		return false;
	}

	if (IsA(node, WithClause))
	{
		WithClause *wc = (WithClause *) node;
		List	   *ctenames = _context->ctenames;
		int			nouter = list_length(ctenames) - list_length(wc->ctes);
		ListCell   *lc;

		/*
		 * The names of CTEs of this WITH clause are at the end of ctenames
		 * list (pushed there by the statement that owns this clause). The
		 * query of not recursive CTE can see only preceding CTEs.
		 */
		Assert(nouter >= 0);

		foreach(lc, wc->ctes)
		{
			CommonTableExpr *cte = lfirst_node(CommonTableExpr, lc);

			if (!wc->recursive)
				_context->ctenames = list_truncate(list_copy(ctenames),
												   nouter + foreach_current_index(lc));

			(void) detect_unqualified_identifiers_walker(cte->ctequery, context);
		}

		_context->ctenames = ctenames;

		return false;
	}
	else if (IsA(node, LockingClause))
	{
		/*
		 * FOR UPDATE OF clause references relations by unqualified names (or
		 * aliases) from FROM clause.
		 */
		return false;
	}
	else if (IsA(node, FuncCall))
	{
		if (list_length(((FuncCall *) node)->funcname) == 1)
		{
			if (esw_level >= 2)
				plpgsql_check_put_error(cstate,
										0, 0,
										"function identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}
	else if (IsA(node, TypeName))
	{
		TypeName   *typname = (TypeName *) node;

		if (!OidIsValid(typname->typeOid) && list_length(typname->names) == 1)
		{
			if (esw_level >= 2)
				plpgsql_check_put_error(cstate,
										0, 0,
										"type identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}
	else if (IsA(node, ColumnRef))
	{
		ColumnRef  *cref = (ColumnRef *) node;

		/* the star (all columns) and PL/pgSQL variables are not columns */
		if (list_length(cref->fields) == 1 &&
			!IsA(linitial(cref->fields), A_Star) &&
			!is_plpgsql_variable(expr, strVal(linitial(cref->fields))))
		{
			if (esw_level >= 3)
				plpgsql_check_put_error(cstate,
										0, 0,
										"column identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}
	else if (IsA(node, RangeVar))
	{
		RangeVar   *rv = (RangeVar *) node;

		/*
		 * CTE or transition table cannot be qualified. But CTE doesn't hide
		 * the table, when it is used as target of DML statement (and
		 * transition table cannot be target of DML statement).
		 */
		if (!rv->schemaname &&
			(list_member_ptr(_context->targets, rv) ||
			 !is_cte_or_transition_table(_context, rv->relname)))
		{
			if (esw_level >= 2)
				plpgsql_check_put_error(cstate,
										0, 0,
										"table identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}
	else if (IsA(node, A_Expr))
	{
		A_Expr	   *a_expr = (A_Expr *) node;

		/*
		 * Operators of other kinds (IN, LIKE, BETWEEN, NULLIF, ...) are
		 * implied by syntax, and cannot be qualified.
		 */
		if ((a_expr->kind == AEXPR_OP ||
			 a_expr->kind == AEXPR_OP_ANY ||
			 a_expr->kind == AEXPR_OP_ALL) &&
			list_length(a_expr->name) == 1)
		{
			if (esw_level >= 4)
				plpgsql_check_put_error(cstate,
										0, 0,
										"operator identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}
	else if (IsA(node, SubLink))
	{
		/* operator of ANY, ALL or row comparison sublink (IN has not any) */
		if (list_length(((SubLink *) node)->operName) == 1)
		{
			if (esw_level >= 4)
				plpgsql_check_put_error(cstate,
										0, 0,
										"operator identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}
	else if (IsA(node, SortBy))
	{
		SortBy	   *sortby = (SortBy *) node;

		/* ORDER BY ... USING operator */
		if (sortby->sortby_dir == SORTBY_USING && list_length(sortby->useOp) == 1)
		{
			if (esw_level >= 4)
				plpgsql_check_put_error(cstate,
										0, 0,
										"operator identifier is not qualified",
										NULL, NULL,
										PLPGSQL_CHECK_WARNING_EXTRA_SECURITY,
										exprLocation(node), expr->query, NULL);
		}
	}

	return raw_expression_tree_walker(node,
									  detect_unqualified_identifiers_walker,
									  context);
}

static void
detect_unqualified_objects(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	detect_unqualified_identifiers_walker_context context;
	ListCell   *lc;

	if (cstate->pragma_vector.disable_extra_security_warnings ||
		cstate->cinfo->extra_security_warnings_level == 0)
		return;

	context.cstate = cstate;
	context.expr = expr;
	context.ctenames = NIL;
	context.targets = NIL;

	foreach(lc, expr->plan->plancache_list)
	{
		CachedPlanSource *cps = (CachedPlanSource *) lfirst(lc);

		if (cps->raw_parse_tree)
		{
			Node	   *parseTree = cps->raw_parse_tree->stmt;

			switch (nodeTag(parseTree))
			{
				case T_InsertStmt:
				case T_DeleteStmt:
				case T_UpdateStmt:

#if PG_VERSION_NUM >= 150000

				case T_MergeStmt:

#endif

				case T_SelectStmt:
				case T_PLAssignStmt:
					detect_unqualified_identifiers_walker(parseTree, &context);
					break;

				case T_CallStmt:
					/* raw_expression_tree_walker doesn't support CallStmt */
					detect_unqualified_identifiers_walker((Node *) ((CallStmt *) parseTree)->funccall,
														  &context);
					break;

				default:
					break;
			}
		}
	}
}

/*
 * Some cstate settings can be deduced from the current cstate->estate
 * and from the expression.
 *
 * One usage is protection against repeated reporting of errors
 * related to repeated referenced cursors.
 */
static void
precheck_cstate_set(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	PLpgSQL_stmt *stmt = cstate->estate->err_stmt;

	if (cstate->in_query_check)
	{
		elog(WARNING, "nested precheck_cstate_set call");
		Assert(cstate->last_expr == expr);
		return;
	}

	cstate->in_query_check = true;

	cstate->last_expr = expr;
	cstate->last_expr_plan_is_valid = false;
	cstate->skip_query_checks = false;

	if ((stmt->cmd_type == PLPGSQL_STMT_OPEN) ||
		(stmt->cmd_type == PLPGSQL_STMT_FETCH))
	{
		PLpgSQL_stmt_open *stmt_open;
		PLpgSQL_var *var;
		plch_cursorvar *cvar;
		bool		expr_is_cursor_query = false;
		bool		expr_is_dynquery = false;

		if (stmt->cmd_type == PLPGSQL_STMT_OPEN)
		{
			stmt_open = (PLpgSQL_stmt_open *) stmt;
			var = (PLpgSQL_var *) (cstate->estate->datums[stmt_open->curvar]);
			cvar = &cstate->cursorvars[stmt_open->curvar];
		}
		else
		{
			PLpgSQL_stmt_fetch *stmt_fetch = (PLpgSQL_stmt_fetch *) stmt;

			var = (PLpgSQL_var *) (cstate->estate->datums[stmt_fetch->curvar]);
			cvar = &cstate->cursorvars[stmt_fetch->curvar];
			stmt_open = cvar->stmt_open;
		}

		if (var && var->cursor_explicit_expr == expr)
		{
			expr_is_cursor_query = true;
			expr_is_dynquery = false;
		}
		else if (stmt_open && stmt_open->query == expr)
		{
			expr_is_cursor_query = true;
			expr_is_dynquery = false;
		}
		else if (stmt_open && stmt_open->dynquery == expr)
		{
			expr_is_cursor_query = true;
			expr_is_dynquery = true;
		}
		else if (stmt_open && stmt_open->dynquery && cstate->is_dynsql)
		{
			expr_is_cursor_query = true;
			expr_is_dynquery = false;
		}

		if (expr_is_cursor_query)
		{
			if (!expr_is_dynquery)
				cvar->query = expr;

			if (stmt->cmd_type == PLPGSQL_STMT_FETCH)
				cstate->skip_query_checks = true;
		}
	}
}

static void
postcheck_cstate_set(PLpgSQL_checkstate *cstate,
					 PLpgSQL_expr *expr, ErrorData *edata)
{
	Assert(cstate->last_expr == expr);

	if (!cstate->in_query_check)
	{
		elog(WARNING, "useless postcheck_cstate_set call");
		return;
	}

	cstate->in_query_check = false;

	cstate->skip_query_checks = false;

	cstate->sqlerrcode = edata ? edata->sqlerrcode : ERRCODE_SUCCESSFUL_COMPLETION;
}


/*
 * plpgsql's parser allows messy syntax like IF var = 10 AND THEN ...
 * In this context, the "AND" is used as a label of expr `var = 10`.
 * Usually, it is a signal of missing part of expression, and some
 * warning should be raised.
 */
static void
expr_should_be_unlabeled(PLpgSQL_checkstate *cstate,
						CachedPlanSource *plansource,
						char *query_str)
{
	RawStmt	   *parsetree = plansource->raw_parse_tree;
	SelectStmt *select_stmt = NULL;

	if (!cstate->cinfo->extra_warnings)
		return;

	/*
	 * This test should be processed on parse tree. On the Query node
	 * is not possible detect explicitly used label. Lot of commonly
	 * used expressions are labeled at this stage (casts, field selection, etc)
	 */
	if (IsA(parsetree->stmt, SelectStmt))
		select_stmt = (SelectStmt *) parsetree->stmt;
	else if (IsA(parsetree->stmt, PLAssignStmt))
	{
		if (IsA(((PLAssignStmt *) parsetree->stmt)->val, SelectStmt))
			select_stmt = (SelectStmt *) ((PLAssignStmt *) parsetree->stmt)->val;
	}

	if (select_stmt)
	{
		if (select_stmt->targetList && IsA(linitial(select_stmt->targetList), ResTarget))
		{
			ResTarget  *rt = (ResTarget *) linitial(select_stmt->targetList);

			if (rt->name)
			{
				StringInfoData str;

				initStringInfo(&str);
				appendStringInfo(&str, "The word \"%s\" is used as a label.", rt->name);

				plpgsql_check_put_error(cstate,
										ERRCODE_SYNTAX_ERROR, 0,
										"the expression has a label",
										str.data,
										"Maybe the expression is not complete or contains some garbage characters.",
										PLPGSQL_CHECK_WARNING_EXTRA,
										exprLocation((Node *) rt), query_str, NULL);
			}
		}
	}
}

/*
 * Generate a prepared plan - this is simplified copy from pl_exec.c Is not
 * necessary to check simple plan. The planning is forced when plancache is
 * not valid.
 */
static void
prepare_plan(PLpgSQL_checkstate *cstate,
			 PLpgSQL_expr *expr,
			 int cursorOptions,
			 ParserSetupHook parser_setup,
			 void *arg,
			 bool is_expression)
{
	Query	   *query;
	CachedPlanSource *plansource = NULL;
	bool		is_valid;

	Assert(cstate->last_expr == expr);

	do
	{
		_prepare_plan(cstate, expr, cursorOptions, parser_setup, arg);
		plansource = plpgsql_check_get_plan_source(cstate, expr->plan);
		if (!plansource)
			return;

		is_valid = plansource->is_valid;

		if (!is_valid)
		{
			if (list_member_ptr(cstate->exprs, expr))
			{
				/* replan plan because it is invalid */
				cstate->exprs = list_delete_ptr(cstate->exprs, expr);
				SPI_freeplan(expr->plan);
			}
			else
			{
				MemoryContext oldcxt;

				/*
				 * The plan was not prepared by this check. It is owned by the
				 * PL/pgSQL executor (or by an outer check), and it can be in
				 * use just now by an outer execution of the function, so it
				 * must not be released. It should not be revalidated here
				 * either, as that would analyze the query with the fake
				 * datums of this check. Detach the plan from the expression,
				 * so that a private plan is prepared instead, and let
				 * release_exprs() return it back at the end of the check.
				 */
				oldcxt = MemoryContextSwitchTo(cstate->check_cxt);
				cstate->detached_plans = lcons(list_make2(expr, expr->plan),
											   cstate->detached_plans);
				MemoryContextSwitchTo(oldcxt);
			}

			expr->plan = NULL;
		}
	}
	while (!is_valid);

	if (cstate->skip_query_checks)
		return;

	if (list_length(expr->plan->plancache_list) > 1)
	{
		ListCell   *lc;

		/*
		 * executed as EXECUTE ' ...; ...'
		 *
		 * in this case plpgsql_check_get_plan_source returns last subplan.
		 * But we can collect volatility for all previous subplans.
		 */
		Assert(cstate->allow_mp && cstate->is_dynsql);

		foreach(lc, expr->plan->plancache_list)
		{
			CachedPlanSource *plansourcesub = (CachedPlanSource *) lfirst(lc);

			if (plansourcesub != (CachedPlanSource *) llast(expr->plan->plancache_list))
			{
				CachedPlan *cplan;

				query = ExprGetQuery(cstate, expr, plansourcesub);
				if (query)
				{
					plpgsql_check_funcexpr(cstate, query, expr->query);
					collect_volatility(cstate, query);
					plpgsql_check_detect_dependency(cstate, query);
				}

				cplan = GetCachedPlan(plansourcesub, NULL, CurrentResourceOwner, NULL);

				prohibit_write_plan(cstate, cplan, expr->query);

				/* disallow BEGIN TRANS, COMMIT, ROLLBACK, .. */
				prohibit_transaction_stmt(cstate, cplan, expr->query);

				ReleaseCachedPlan(cplan, CurrentResourceOwner);
			}
		}
	}

	query = ExprGetQuery(cstate, expr, plansource);
	if (!query)
		return;

	/* there checks are common on every expr/query */
	detect_unqualified_objects(cstate, expr);
	plpgsql_check_funcexpr(cstate, query, expr->query);
	collect_volatility(cstate, query);
	plpgsql_check_detect_dependency(cstate, query);

	if (is_expression)
	{
		/* check unlabeled expr only when expr is pure */
		if (check_pure_expr(cstate, query, expr->query))
			expr_should_be_unlabeled(cstate, plansource, expr->query);
	}
	else
	{
		if (cstate->estate && cstate->cinfo->performance_warnings)
		{
			PLpgSQL_stmt *stmt = cstate->estate->err_stmt;

			if (stmt)
			{
				bool		have_into = false;
				PLpgSQL_variable *target;

				if (stmt->cmd_type == PLPGSQL_STMT_EXECSQL)
				{
					have_into = ((PLpgSQL_stmt_execsql *) stmt)->into;
					target = ((PLpgSQL_stmt_execsql *) stmt)->target;

					if (have_into && target->dtype == PLPGSQL_DTYPE_ROW)
					{
						PLpgSQL_row *row = (PLpgSQL_row *) target;

						if (row->nfields == 1 &&
							plpgsql_check_is_internal_variable(cstate, target))
						{
							if (is_pure_expr(cstate, query, expr->query))
							{
								plpgsql_check_put_error(cstate,
														0, 0,
														"detected \"SELECT expr INTO variable\"",
														"This obsolete syntax of assigning can be slow.",
														"Use syntax \"variable := expr\" instead.",
														PLPGSQL_CHECK_WARNING_PERFORMANCE,
														0, expr->query, NULL);
							}
						}
					}
				}
			}
		}
	}
}

/*
 * Prepare a plan for expression without any additional checks. Used by
 * the table pragmas generator, where only successful planning of the
 * statement is interesting.
 */
void
plch_expr_prepare_plan(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	PG_TRY();
	{
		precheck_cstate_set(cstate, expr);
		prepare_plan(cstate, expr, 0, NULL, NULL, false);
		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(cstate->check_cxt);
		edata = CopyErrorData();

		postcheck_cstate_set(cstate, expr, edata);

		FreeErrorData(edata);

		PG_RE_THROW();
	}
	PG_END_TRY();
}

static const char *
volatility_to_string(const char volatility)
{
	switch (volatility)
	{
		case PROVOLATILE_VOLATILE:
			return "VOLATILE";

		case PROVOLATILE_STABLE:
			return "STABLE";

		case PROVOLATILE_IMMUTABLE:
			return "IMMUTABLE";

		default:
			elog(ERROR, "unknown volatility '%c'", volatility);
	}
}

/*
 * Update function's volatility flag by query
 */
static void
collect_volatility(PLpgSQL_checkstate *cstate, Query *query)
{
	bool		nowarning = false;

	if (cstate->skip_volatility_check)
		return;

	if ((cstate->cinfo->performance_warnings &&
		 cstate->volatility != PROVOLATILE_VOLATILE) ||
		(cstate->cinfo->other_warnings))
	{
		char		curr_volatility;

		if (query->commandType == CMD_SELECT)
		{
			if (!query->hasModifyingCTE && !query->hasForUpdate)
			{
				/* there is chance so query will be immutable */
				if (plpgsql_check_contain_volatile_functions((Node *) query, cstate))
					curr_volatility = PROVOLATILE_VOLATILE;
				else if (!plpgsql_check_contain_mutable_functions((Node *) query, cstate))
				{
					if (plpgsql_check_has_rtable(query))
						curr_volatility = PROVOLATILE_STABLE;
					else
						curr_volatility = PROVOLATILE_IMMUTABLE;
				}
				else
					curr_volatility = PROVOLATILE_STABLE;
			}
			else
			{
				curr_volatility = PROVOLATILE_VOLATILE;
			}
		}
		else
		{
			/* not read only statements require VOLATILE flag */
			curr_volatility = PROVOLATILE_VOLATILE;

			/*
			 * In this case the error will be raised when function is not
			 * volatile, so we don't want to raise redundant warning.
			 */
			nowarning = true;
		}

		if (cstate->cinfo->other_warnings && !nowarning)
		{
			const char *volatility_name = NULL;
			const char *func_volatility_name = NULL;

			if (curr_volatility != PROVOLATILE_IMMUTABLE &&
				cstate->decl_volatility == PROVOLATILE_IMMUTABLE)
			{
				volatility_name = volatility_to_string(curr_volatility);
				func_volatility_name = "IMMUTABLE";
			}
			else if (curr_volatility == PROVOLATILE_VOLATILE &&
					 cstate->decl_volatility == PROVOLATILE_STABLE)
			{
				volatility_name = "VOLATILE";
				func_volatility_name = "STABLE";
			}

			if (volatility_name)
			{
				StringInfoData message;

				initStringInfo(&message);

				appendStringInfo(&message, "routine is marked as %s, but expression is %s",
								 func_volatility_name,
								 volatility_name);

				plpgsql_check_put_error(cstate,
										0, -1,
										message.data,
										"there is a risk of unwanted behave",
										"When you fix this issue, please, recheck other functions that uses this function.",
										PLPGSQL_CHECK_WARNING_OTHERS,
										0, NULL, NULL);

				pfree(message.data);
				message.data = NULL;
			}
		}

		if (cstate->volatility == PROVOLATILE_IMMUTABLE)
			cstate->volatility = curr_volatility;
		else if (cstate->volatility == PROVOLATILE_STABLE &&
				 curr_volatility == PROVOLATILE_VOLATILE)
			cstate->volatility = curr_volatility;
	}
}

/*
 * Validate plan and returns related node.
 */
CachedPlanSource *
plpgsql_check_get_plan_source(PLpgSQL_checkstate *cstate, SPIPlanPtr plan)
{
	CachedPlanSource *plansource = NULL;
	int			nplans;

	if (plan == NULL || plan->magic != _SPI_PLAN_MAGIC)
		elog(ERROR, "cached plan is not valid plan");

	nplans = list_length(plan->plancache_list);
	if (nplans > 1)
	{
		/*
		 * We can allow multiple plans for commands executed by EXECUTE
		 * command. Result of last plan is result. But it can be allowed only
		 * in main query - not in parameters.
		 */
		if (cstate->allow_mp)
		{
			/* take last */
			plansource = (CachedPlanSource *) llast(plan->plancache_list);
			cstate->found_mp = true;
		}
		else
			elog(ERROR, "plan is not a single execution plan");
	}
	else if (nplans == 1)
		plansource = (CachedPlanSource *) linitial(plan->plancache_list);

	return plansource;
}

/*
 * Check if query holds just an expression
 *
 */
static bool
is_pure_expr(PLpgSQL_checkstate *cstate, Query *query, char *query_str)
{
	Node	   *n;

	/* only restarget can be assigned in pure expression */
	if (query->rtable)
		return false;

	if (query->distinctClause)
		return false;

	if (query->groupClause)
		return false;

	if (query->havingQual)
		return false;

	if (!query->targetList)
		return false;

	if (list_length(query->targetList) > 1)
		return false;

	n = (Node *) linitial(query->targetList);

	if (!IsA(n, TargetEntry))
		return false;

	/*
	 * unfortunately, the resname should not be checked, postgres uses
	 * ?column?, varname, or type names, ...
	 */

	return true;
}

static bool
check_pure_expr(PLpgSQL_checkstate *cstate, Query *query, char *query_str)
{
	if (!cstate->cinfo->extra_warnings)
		return true;

	if (!is_pure_expr(cstate, query, query_str))
	{
		plpgsql_check_put_error(cstate,
								ERRCODE_SYNTAX_ERROR, 0,
								"expression is not pure expression",
								"there is a possibility of unwanted behave",
								"Maybe you forgot to use a semicolon.",
								PLPGSQL_CHECK_WARNING_EXTRA,
								exprLocation((Node *) query->targetList), query_str, NULL);

		return false;
	}

	return true;
}

/*
 * Process plpgsql_check pragmas written inside the checked function's
 * body. The pragma can be entered as a plpgsql_check_pragma function
 * call with constant string arguments, or (only in PERFORM statements)
 * as a string constant with the "PRAGMA:" prefix. Returns true, when
 * the statement was recognized as a pragma.
 */
bool
plch_apply_inline_pragmas(PLpgSQL_checkstate *cstate, SelectStmt *selectStmt,
						  PLpgSQL_nsitem *ns, int lineno, bool is_perform_stmt)
{
	bool		was_pragma = false;

	if (selectStmt->targetList && IsA(linitial(selectStmt->targetList), ResTarget))
	{
		ResTarget  *rt = (ResTarget *) linitial(selectStmt->targetList);

		if (rt->val && IsA(rt->val, A_Const))
		{
			A_Const    *ac = (A_Const *) rt->val;
			char	   *str = NULL;

#if PG_VERSION_NUM < 150000

			if (ac->val.type == T_String)
				str = strVal(&(ac->val));

#else

			if (!ac->isnull && IsA(&ac->val, String))
				str = strVal(&(ac->val));

#endif

			if (str && is_perform_stmt)
			{
				while (*str == ' ')
					str++;

				if (strncasecmp(str, "pragma:", 7) == 0)
				{
					was_pragma = true;

					plpgsql_check_pragma_apply(cstate, str + 7, ns, lineno);
				}
			}
		}
		else if (rt->val && IsA(rt->val, FuncCall))
		{
			char	   *funcname;
			char	   *schemaname;
			FuncCall   *fc = (FuncCall *) rt->val;

			DeconstructQualifiedName(fc->funcname, &schemaname, &funcname);

			if (strcmp(funcname, "plpgsql_check_pragma") == 0)
			{
				ListCell   *lc;

				was_pragma = true;

				foreach(lc, fc->args)
				{
					Node	   *arg = (Node *) lfirst(lc);

					if (IsA(arg, A_Const))
					{
						A_Const    *ac = (A_Const *) arg;

#if PG_VERSION_NUM < 150000

						if (ac->val.type == T_String)
							plpgsql_check_pragma_apply(cstate, strVal(&(ac->val)), ns, lineno);

#else

						if (!ac->isnull && IsA(&ac->val, String))
							plpgsql_check_pragma_apply(cstate, strVal(&(ac->val)), ns, lineno);

#endif

					}
				}
			}
		}
	}

	return was_pragma;
}

/*
 * Returns Query node for expression
 *
 */
static Query *
ExprGetQuery(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, CachedPlanSource *plansource)
{
	Query	   *result = NULL;

	Assert(plansource);
	Assert(plansource->is_valid);

	if (!plansource->query_list)
		elog(ERROR, "missing plan in plancache source");

	/*
	 * query_list has more fields, when rules are used. There can be
	 * combination INSERT; NOTIFY
	 */
	if (list_length(plansource->query_list) > 1)
	{
		ListCell   *lc;
		CmdType		first_ctype = CMD_UNKNOWN;
		bool		first = true;

		foreach(lc, plansource->query_list)
		{
			Query	   *query = (Query *) lfirst(lc);

			if (first)
			{
				first = false;
				first_ctype = query->commandType;
				result = query;
			}
			else
			{
				/*
				 * When current command is SELECT, then first command should
				 * be SELECT too
				 */
				if (query->commandType == CMD_SELECT)
				{
					if (first_ctype != CMD_SELECT)
						ereport(ERROR,
								(errmsg("there is not single query"),
								 errdetail("plpgsql_check cannot detect result type"),
								 errhint("Probably there are some unsupported (by plpgsql_check) rules on related tables")));

					result = query;
				}
			}
		}
	}
	else
		result = linitial(plansource->query_list);

	cstate->was_pragma = false;

	/* the test of PRAGMA function call */
	if (result->commandType == CMD_SELECT)
	{
		if (plansource->raw_parse_tree &&
			plansource->raw_parse_tree->stmt &&
			IsA(plansource->raw_parse_tree->stmt, SelectStmt))
		{
			bool		is_perform_stmt;
			int			lineno = 0;

			is_perform_stmt = (cstate->estate &&
							   cstate->estate->err_stmt &&
							   cstate->estate->err_stmt->cmd_type == PLPGSQL_STMT_PERFORM);

			if (cstate->estate && cstate->estate->err_stmt)
				lineno = cstate->estate->err_stmt->lineno;

			cstate->was_pragma =
				plch_apply_inline_pragmas(cstate,
										  (SelectStmt *) plansource->raw_parse_tree->stmt,
										  expr->ns, lineno, is_perform_stmt);
		}
	}

	return result;
}

/*
 * Operations that requires cached plan
 *
 */

/*
 * Returns cached plan from plan cache.
 *
 */
static CachedPlan *
get_cached_plan(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, bool *has_result_desc)
{
	CachedPlanSource *plansource = NULL;
	CachedPlan *cplan;

	Assert(cstate->last_expr == expr);

	plansource = plpgsql_check_get_plan_source(cstate, expr->plan);

	/* the plan can be empty */
	if (!plansource)
	{
		*has_result_desc = false;
		cstate->last_expr_plan_is_valid = true;
		return NULL;
	}

	*has_result_desc = plansource->resultDesc ? true : false;

	cplan = GetCachedPlan(plansource, NULL, CurrentResourceOwner, NULL);

	Assert(cstate->last_expr == expr);
	cstate->last_expr_plan_is_valid = true;

	return cplan;
}

/*
 * Process common checks on cached plan
 *
 */
static void
plan_checks(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str)
{
	if (cstate->skip_query_checks)
		return;

	/* disallow write op in read only function */
	prohibit_write_plan(cstate, cplan, query_str);

	/* detect bad casts in quals */
	check_fishy_qual(cstate, cplan, query_str);

	/* disallow BEGIN TRANS, COMMIT, ROLLBACK, .. */
	prohibit_transaction_stmt(cstate, cplan, query_str);
}

/*
 * Raise a error when plan is not read only
 */
static void
prohibit_write_plan(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str)
{
	ListCell   *lc;

	if (!cstate->estate->readonly_func)
		return;

	foreach(lc, cplan->stmt_list)
	{

		PlannedStmt *pstmt = (PlannedStmt *) lfirst(lc);

		if (!CommandIsReadOnly(pstmt))
		{
			StringInfoData message;

			initStringInfo(&message);

			appendStringInfo(&message,
							 "%s is not allowed in a non volatile function",
							 GetCommandTagName(CreateCommandTag((Node *) pstmt)));

			plpgsql_check_put_error(cstate,
									ERRCODE_FEATURE_NOT_SUPPORTED, 0,
									message.data,
									NULL,
									NULL,
									PLPGSQL_CHECK_ERROR,
									0, query_str, NULL);

			pfree(message.data);
			message.data = NULL;
		}
	}
}

/*
 * Raise a error when plan is a transactional statement
 */
static void
prohibit_transaction_stmt(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str)
{
	ListCell   *lc;

	foreach(lc, cplan->stmt_list)
	{
		Node	   *pstmt = (Node *) lfirst(lc);

		/* PostgtreSQL 10 can have one level of nesting more */
		if (IsA(pstmt, PlannedStmt))
		{
			PlannedStmt *planstmt = (PlannedStmt *) pstmt;

			if (planstmt->commandType == CMD_UTILITY)
				pstmt = (Node *) planstmt->utilityStmt;
		}

		if (IsA(pstmt, TransactionStmt))
		{
			plpgsql_check_put_error(cstate,
									ERRCODE_FEATURE_NOT_SUPPORTED, 0,
									"cannot begin/end transactions in PL/pgSQL",
									NULL,
									"Use a BEGIN block with an EXCEPTION clause instead.",
									PLPGSQL_CHECK_ERROR,
									0, query_str, NULL);
		}
	}
}

/*
 * Raise a performance warning when plan hash fishy qual
 */
static void
check_fishy_qual(PLpgSQL_checkstate *cstate, CachedPlan *cplan, char *query_str)
{
	ListCell   *lc;

	if (!cstate->cinfo->performance_warnings)
		return;

	foreach(lc, cplan->stmt_list)
	{
		Param	   *param;
		PlannedStmt *pstmt = (PlannedStmt *) lfirst(lc);
		Plan	   *plan = NULL;

		/* Only plans can contains fishy quals */
		if (!IsA(pstmt, PlannedStmt))
			continue;

		plan = pstmt->planTree;

		if (plpgsql_check_qual_has_fishy_cast(pstmt, plan, &param))
		{
			plpgsql_check_put_error(cstate,
									ERRCODE_DATATYPE_MISMATCH, 0,
									"implicit cast of attribute caused by different PLpgSQL variable type in WHERE clause",
									"An index of some attribute cannot be used, when variable, used in predicate, has not right type like a attribute",
									"Check a variable type - int versus numeric",
									PLPGSQL_CHECK_WARNING_PERFORMANCE,
									param->location,
									query_str, NULL);
		}
	}
}

static Node *
_plpgsql_check_expr_get_node(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, bool force_plan_checks)
{
	PlannedStmt *_stmt;
	CachedPlan *cplan;
	Node	   *result = NULL;
	bool		has_result_desc;

	cplan = get_cached_plan(cstate, expr, &has_result_desc);
	if (!has_result_desc)
		elog(ERROR, "expression does not return data");

	/* do all checks for this plan, reduce a access to plan cache */
	if (force_plan_checks)
		plan_checks(cstate, cplan, expr->query);

	_stmt = (PlannedStmt *) linitial(cplan->stmt_list);

	if (has_result_desc && IsA(_stmt, PlannedStmt) && _stmt->commandType == CMD_SELECT)
	{
		Plan	   *_plan;

		_plan = _stmt->planTree;

		if ((IsA(_plan, Result) || IsA(_plan, ProjectSet)) && list_length(_plan->targetlist) == 1)
		{
			TargetEntry *tle;

			tle = (TargetEntry *) linitial(_plan->targetlist);

			/*
			 * plpgsql_check in active mode doesn't generate one shot plans,
			 * so there should not be a risk of memory releasing plan context
			 * by ReleaseCachedPlan, and poisoning memory referenced by result
			 * pointer. On second hand, return direct pointer is dirty (when
			 * plan is "released" immediately. Using copyObject is probably
			 * not necessary, but it is more robust, safe and reduces possible
			 * bugs in future.
			 */
			result = copyObject((Node *) tle->expr);
		}
	}

	ReleaseCachedPlan(cplan, CurrentResourceOwner);

	return result;
}

/*
 * Wrapper for _plpgsql_check_expr_get_node callable from outside.
 * don't call this routine inside this module, because it starts
 * query check process, and usually in routines inside this module,
 * this process is started already (you can check cstate->in_query_check
 * state flag).
 */
Node *
plpgsql_check_expr_get_node(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, bool force_plan_checks)
{
	Node	   *result;

	precheck_cstate_set(cstate, expr);

	PG_TRY();
	{
		result = _plpgsql_check_expr_get_node(cstate, expr, force_plan_checks);
		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(cstate->check_cxt);
		edata = CopyErrorData();

		postcheck_cstate_set(cstate, expr, edata);
		FreeErrorData(edata);

		PG_RE_THROW();
	}
	PG_END_TRY();

	return result;
}


/*
 * Returns Const Value from expression if it is possible.
 *
 * Ensure all plan related checks on expression.
 *
 */
static Const *
expr_get_const(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	Node	   *node = _plpgsql_check_expr_get_node(cstate, expr, true);

	if (node && node->type == T_Const)
		return (Const *) node;

	return NULL;
}

/*
 * Returns true, when expr is constant NULL
 *
 */
static bool
is_const_null_expr(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	Const	   *c;

	c = expr_get_const(cstate, expr);

	return c && c->constisnull ? true : false;
}

char *
plpgsql_check_const_to_string(Node *node, int *location)
{
	if (IsA(node, Const))
	{
		Const	   *c = (Const *) node;

		if (location)
			*location = c->location;

		if (!c->constisnull)
		{
			Oid			typoutput;
			bool		typisvarlena;

			getTypeOutputInfo(c->consttype, &typoutput, &typisvarlena);

			return OidOutputFunctionCall(typoutput, c->constvalue);
		}
	}

	return NULL;
}

static char *
plpgsql_check_get_tracked_const(PLpgSQL_checkstate *cstate, Node *node)
{
	if (!cstate->strconstvars)
		return NULL;

	if (cstate->pragma_vector.disable_constants_tracing)
		return NULL;

	if (!cstate->is_dynsql && IsA(node, Param))
	{
		Param	   *p = (Param *) node;

		if (p->paramkind == PARAM_EXTERN && p->paramid > 0 && p->location != -1)
		{
			int			dno = p->paramid - 1;

			/*
			 * The paramid is calculated by PLpgSQL compiler. And then should
			 * should be correct. User has not possibility to change paramid
			 * in static queries (dynamic queries are different case, but its
			 * are prohibited in this path).
			 */
			if (cstate->strconstvars[dno])
				return cstate->strconstvars[dno];
		}
	}
	else if (IsA(node, CoerceViaIO))
	{
		CoerceViaIO *coerce = (CoerceViaIO *) node;
		bool		typispreferred;
		char		typcategory;

		get_type_category_preferred(coerce->resulttype, &typcategory, &typispreferred);
		if (typcategory == 'S')
			return plpgsql_check_get_tracked_const(cstate, (Node *) coerce->arg);
	}

	return NULL;
}

char *
plpgsql_check_get_const_string(PLpgSQL_checkstate *cstate, Node *node, int *location)
{
	char	   *str;

	if (location)
		*location = -1;

	str = plpgsql_check_const_to_string(node, location);

	if (!str)
		str = plpgsql_check_get_tracked_const(cstate, node);

	return str;
}

/*
 * Returns string representation of the value of the expression, when the
 * expression is a not null constant or a variable with traced constant
 * value. Otherwise returns NULL.
 *
 * The plan checks are not done here. The expression should be checked
 * before (and the plan checks would be raised twice).
 */
char *
plpgsql_check_expr_get_string(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, int *location)
{

	Node	   *node = plpgsql_check_expr_get_node(cstate, expr, false);

	if (!node)
		return NULL;

	return plpgsql_check_get_const_string(cstate, node, location);
}

static char *
_plpgsql_check_expr_get_string(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr, int *location)
{

	Node	   *node = _plpgsql_check_expr_get_node(cstate, expr, false);

	if (!node)
		return NULL;

	return plpgsql_check_get_const_string(cstate, node, location);
}


static void
force_plan_checks(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	CachedPlan *cplan;
	bool		has_result_desc;

	cplan = get_cached_plan(cstate, expr, &has_result_desc);
	if (!cplan)
		return;

	/* do all checks for this plan, reduce a access to plan cache */
	plan_checks(cstate, cplan, expr->query);

	ReleaseCachedPlan(cplan, CurrentResourceOwner);
}

/*
 * No casts, no other checks
 *
 */
void
plpgsql_check_expr_generic(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	ResourceOwner oldowner;
	MemoryContext oldCxt = CurrentMemoryContext;

	oldowner = CurrentResourceOwner;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldCxt);

	precheck_cstate_set(cstate, expr);

	PG_TRY();
	{
		prepare_plan(cstate, expr, 0, NULL, NULL, true);
		force_plan_checks(cstate, expr);

		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldCxt);
		edata = CopyErrorData();
		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, edata);

		/*
		 * If fatal_errors is true, we just propagate the error up to the
		 * highest level. Otherwise the error is appended to our current list
		 * of errors, and we continue checking.
		 */
		if (cstate->cinfo->fatal_errors)
			ReThrowError(edata);

		plpgsql_check_put_error_edata(cstate, edata);
		FreeErrorData(edata);

		MemoryContextSwitchTo(oldCxt);
	}
	PG_END_TRY();
}

void
plpgsql_check_expr_generic_with_parser_setup(PLpgSQL_checkstate *cstate,
											 PLpgSQL_expr *expr,
											 ParserSetupHook parser_setup,
											 void *arg)
{
	ResourceOwner oldowner;
	MemoryContext oldCxt = CurrentMemoryContext;

	precheck_cstate_set(cstate, expr);

	oldowner = CurrentResourceOwner;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldCxt);

	PG_TRY();
	{
		prepare_plan(cstate, expr, 0, parser_setup, arg, false);
		force_plan_checks(cstate, expr);

		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldCxt);
		edata = CopyErrorData();
		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, edata);

		/*
		 * If fatal_errors is true, we just propagate the error up to the
		 * highest level. Otherwise the error is appended to our current list
		 * of errors, and we continue checking.
		 */
		if (cstate->cinfo->fatal_errors)
			ReThrowError(edata);

		plpgsql_check_put_error_edata(cstate, edata);
		FreeErrorData(edata);

		MemoryContextSwitchTo(oldCxt);
	}
	PG_END_TRY();
}

/*
 * Top level checks - forces prepare_plan, protected by subtransaction.
 *
 */

/*
 * Verify to possible cast to bool, integer, ..
 *
 */
void
plpgsql_check_expr_with_scalar_type(PLpgSQL_checkstate *cstate,
									PLpgSQL_expr *expr,
									Oid expected_typoid,
									bool required)
{
	ResourceOwner oldowner;
	MemoryContext oldCxt = CurrentMemoryContext;

	if (!expr)
	{
		if (required)
			ereport(ERROR,
					(errcode(ERRCODE_SYNTAX_ERROR),
					 errmsg("required expression is empty")));

		return;
	}

	precheck_cstate_set(cstate, expr);

	oldowner = CurrentResourceOwner;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldCxt);

	PG_TRY();
	{
		TupleDesc	tupdesc;
		bool		is_immutable_null;

		prepare_plan(cstate, expr, 0, NULL, NULL, true);
		/* record all variables used by the query */
		cstate->used_variables = bms_add_members(cstate->used_variables, expr->paramnos);

		tupdesc = plpgsql_check_expr_get_desc(cstate, expr, false, true, true, NULL);
		is_immutable_null = is_const_null_expr(cstate, expr);

		if (tupdesc)
		{
			/* when we know value or type */
			if (!is_immutable_null)
			{
				if (tupdesc->natts != 1)
					ereport(ERROR,
							(errcode(ERRCODE_DATATYPE_MISMATCH),
							 errmsg("unexpected non-scalar value")));

				plpgsql_check_assign_to_target_type(cstate,
													expected_typoid, -1,
													TupleDescAttr(tupdesc, 0)->atttypid,
													is_immutable_null,
													-1);
			}

			ReleaseTupleDesc(tupdesc);
		}

		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldCxt);
		edata = CopyErrorData();
		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, edata);

		/*
		 * If fatal_errors is true, we just propagate the error up to the
		 * highest level. Otherwise the error is appended to our current list
		 * of errors, and we continue checking.
		 */
		if (cstate->cinfo->fatal_errors)
			ReThrowError(edata);

		plpgsql_check_put_error_edata(cstate, edata);
		FreeErrorData(edata);

		MemoryContextSwitchTo(oldCxt);
	}
	PG_END_TRY();
}

/*
 * Checks the expression of RETURN or RETURN NEXT (is_expression is true),
 * or the query of RETURN QUERY (is_expression is false).
 *
 */
void
plpgsql_check_returned_expr_with_parser_setup(PLpgSQL_checkstate *cstate,
											  PLpgSQL_expr *expr,
											  bool is_expression,
											  ParserSetupHook parser_setup,
											  void *arg)
{
	PLpgSQL_execstate *estate = cstate->estate;
	PLpgSQL_function *func = estate->func;
	bool		is_return_query = !is_expression;

	ResourceOwner oldowner;
	MemoryContext oldCxt = CurrentMemoryContext;

	oldowner = CurrentResourceOwner;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldCxt);

	precheck_cstate_set(cstate, expr);

	PG_TRY();
	{
		TupleDesc	tupdesc;
		bool		is_immutable_null;
		Oid			first_level_typ = InvalidOid;

		prepare_plan(cstate, expr, 0, parser_setup, arg, is_expression);

		/*
		 * record all variables used by the query, should be after
		 * prepare_plan. Note: expr->paramnos should be empty for dynamic
		 * queries.
		 */
		cstate->used_variables = bms_add_members(cstate->used_variables, expr->paramnos);

		tupdesc = plpgsql_check_expr_get_desc(cstate, expr,
											  false, is_expression,
											  is_expression, &first_level_typ);

		is_immutable_null = is_const_null_expr(cstate, expr);

		/* try to identify obsolete return refcursor's value */
		if (cstate->estate->func->fn_rettype == REFCURSOROID &&
			cstate->cinfo->compatibility_warnings)
		{
			Node	   *node = _plpgsql_check_expr_get_node(cstate, expr, false);
			bool		is_ok = true;

			if (node && IsA((Node *) node, Const))
			{
				/* only NULL constant argument is ok */
				if (!((Const *) node)->constisnull)
					is_ok = false;
			}
			else if (node && IsA((Node *) node, Param))
			{
				/* only variable of refcursor is ok */
				if (((Param *) node)->paramtype != REFCURSOROID)
					is_ok = false;
			}
			else
				is_ok = false;

			if (!is_ok)
				plpgsql_check_put_error(cstate,
										0, 0,
										"obsolete setting of refcursor or cursor variable",
										"Internal name of cursor should not be specified by users.",
										NULL,
										PLPGSQL_CHECK_WARNING_COMPATIBILITY,
										0, NULL, NULL);
		}

		if (!func->fn_retistuple && is_expression && type_is_rowtype(first_level_typ))
		{
			/*
			 * PL/pgSQL try to use IO conversion, so we are not sure, how this
			 * conversion is strict. But We can be sure so any composite
			 * cannot be converted to any numeric.
			 */
			if (!is_immutable_null)
			{
				bool		typispreferred;
				char		typcategory;
				Oid			base_rettype;

				base_rettype = getBaseType(func->fn_rettype);

				get_type_category_preferred(base_rettype, &typcategory, &typispreferred);

				/*
				 * when source type is composite, and target is numeric, then
				 * there is a high probability of some error.
				 */
				if (typcategory == 'N')
					plpgsql_check_put_error(cstate,
											ERRCODE_DATATYPE_MISMATCH, 0,
											"cannot return composite value from function returning number",
											NULL,
											NULL,
											PLPGSQL_CHECK_ERROR,
											0, NULL, NULL);
			}
		}

		if (tupdesc)
		{
			/* enforce check for trigger function - result must be composite */
			if (func->fn_retistuple && is_expression
				&& !((tupdesc->natts > 0 && type_is_rowtype(TupleDescAttr(tupdesc, 0)->atttypid)) ||
					 type_is_rowtype(first_level_typ) || tupdesc->natts > 1))
			{
				/* but we should to allow NULL */
				if (!is_immutable_null)
					plpgsql_check_put_error(cstate,
											ERRCODE_DATATYPE_MISMATCH, 0,
											"cannot return non-composite value from function returning composite type",
											NULL,
											NULL,
											PLPGSQL_CHECK_ERROR,
											0, NULL, NULL);
			}

			/*
			 * tupmap is used when function returns tuple or RETURN QUERY was
			 * used
			 */
			else if (func->fn_retistuple || is_return_query)
			{
				/* should to know expected result */
				if (!cstate->fake_rtd && estate->rsi && IsA(estate->rsi, ReturnSetInfo))
				{
					TupleDesc	rettupdesc = estate->rsi->expectedDesc;
					TupleConversionMap *tupmap;

					tupmap = convert_tuples_by_position(tupdesc, rettupdesc,
														!is_expression ? gettext_noop("structure of query does not match function result type")
														: gettext_noop("returned record type does not match expected record type"));

					if (tupmap)
						free_conversion_map(tupmap);
				}
			}
			else if (tupdesc->natts > 0)
			{
				/* returns scalar */
				if (!IsPolymorphicType(func->fn_rettype))
				{
					plpgsql_check_assign_to_target_type(cstate,
														func->fn_rettype, -1,
														TupleDescAttr(tupdesc, 0)->atttypid,
														is_immutable_null,
														-1);
				}
			}

			ReleaseTupleDesc(tupdesc);
		}

		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldCxt);
		edata = CopyErrorData();
		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, edata);

		/*
		 * If fatal_errors is true, we just propagate the error up to the
		 * highest level. Otherwise the error is appended to our current list
		 * of errors, and we continue checking.
		 */
		if (cstate->cinfo->fatal_errors)
			ReThrowError(edata);

		plpgsql_check_put_error_edata(cstate, edata);
		FreeErrorData(edata);

		MemoryContextSwitchTo(oldCxt);
	}
	PG_END_TRY();
}

void
plpgsql_check_returned_expr(PLpgSQL_checkstate *cstate,
							PLpgSQL_expr *expr,
							bool is_expression)
{
	plpgsql_check_returned_expr_with_parser_setup(cstate, expr, is_expression, NULL, NULL);
}

/*
 * Forget the traced constant value of the variable (when the variable
 * gets a value that is not known at check time).
 */
void
plpgsql_check_reset_strconstvar(PLpgSQL_checkstate *cstate, int dno)
{
	if (cstate->strconstvars && cstate->strconstvars[dno])
	{
		pfree(cstate->strconstvars[dno]);
		cstate->strconstvars[dno] = NULL;
	}
}

/*
 * Release all string constants related to variables from row variable
 */
static void
free_string_constant(PLpgSQL_checkstate *cstate, PLpgSQL_row *row)
{
	int			fnum;

	for (fnum = 0; fnum < row->nfields; fnum++)
	{
		PLpgSQL_datum *field;
		int			varno = row->varnos[fnum];

		/* skip dropped fields */
		if (varno < 0)
			continue;

		/* the assigned value is not constant, reset current */
		if (cstate->strconstvars && cstate->strconstvars[varno])
		{
			pfree(cstate->strconstvars[varno]);
			cstate->strconstvars[varno] = NULL;
		}

		field = cstate->estate->datums[varno];

		if (field->dtype == PLPGSQL_DTYPE_ROW)
			free_string_constant(cstate, (PLpgSQL_row *) field);
	}
}

static void
plpgsql_check_expr_as_rvalue_with_parser_setup_fatal(PLpgSQL_checkstate *cstate,
													 PLpgSQL_expr *expr,
													 PLpgSQL_rec *targetrec,
													 PLpgSQL_row *targetrow,
													 int targetdno,
													 bool use_element_type,
													 bool is_expression,
													 ParserSetupHook parser_setup,
													 void *arg)
{
	TupleDesc	tupdesc;
	bool		is_immutable_null;
	volatile bool expand = true;
	Oid			first_level_typoid;
	Oid			expected_typoid = InvalidOid;
	int			expected_typmod = InvalidOid;

	/*
	 * The expression belongs to the (cached) compiled function, and the
	 * PL/pgSQL executor uses target_param to decide if the target variable
	 * can be modified in place (an optimization of expanded objects). We set
	 * it for the time of the check only (for statements like FOREACH or
	 * integer FOR, PL/pgSQL doesn't set it), so we have to restore it.
	 */
	int			save_target_param = expr->target_param;

	if (targetdno != -1)
	{
		plpgsql_check_target(cstate, targetdno, &expected_typoid, &expected_typmod);

		/*
		 * When target variable is not composite, then we should not expand
		 * result tupdesc.
		 */
		if (!type_is_rowtype(expected_typoid))
			expand = false;

		expr->target_param = targetdno;
	}
	else
		expr->target_param = -1;

	/*
	 * SELECT INTO for composite target type doesn't do expand.
	 */
	if (targetrec || targetrow)
	{
		if (cstate->estate)
		{
			PLpgSQL_stmt *stmt = cstate->estate->err_stmt;

			if (stmt &&
				(stmt->cmd_type == PLPGSQL_STMT_EXECSQL ||
				 stmt->cmd_type == PLPGSQL_STMT_DYNEXECUTE ||
				 stmt->cmd_type == PLPGSQL_STMT_CALL))
			{
				expand = false;
			}
		}
	}

	precheck_cstate_set(cstate, expr);

	PG_TRY();
	{
		char	   *local_err_text;
		bool		free_local_err_text;

		if (cstate->estate->err_text)
		{
			local_err_text = (char *) cstate->estate->err_text;
			free_local_err_text = false;
		}
		else if (cstate->estate->err_stmt)
		{
			local_err_text = plpgsql_check_prepare_err_text_with_target_vardecl(cstate, cstate->estate->err_stmt, -1);
			free_local_err_text = local_err_text != NULL;
		}
		else
		{
			local_err_text = NULL;
			free_local_err_text = false;
		}

		prepare_plan(cstate, expr, 0, parser_setup, arg, is_expression);

		if (expr->target_param != -1)
		{
			int			target_dno = expr->target_param;
			Node	   *node;
			Oid			target_typoid = InvalidOid;
			Oid			value_typoid = InvalidOid;

			node = _plpgsql_check_expr_get_node(cstate, expr, false);

			if (node && exprType((Node *) node) != expected_typoid)
			{
				char	   *str;

				/* When expr is constant string, try it cast to target type */
				str = plpgsql_check_get_const_string(cstate, node, NULL);
				if (str)
				{
					Oid			expr_typoid = exprType((Node *) node);

					if (!type_is_rowtype(expr_typoid) && !type_is_rowtype(expected_typoid))
					{
						Oid			infunc;
						Oid			intypeioparam;
						Oid			typeid;

						typeid = use_element_type ? get_array_type(expected_typoid) : expected_typoid;

						/*
						 * Assignment casts, including element casts in an
						 * array, need not agree with textual input.
						 *
						 * get_array_type() returns InvalidOid when no array
						 * type exists for expected_typoid - for instance when
						 * the loop variable of a FOREACH ... IN ARRAY is
						 * itself an array type.  There is then no target type
						 * to probe, and getTypeInputInfo(InvalidOid) would
						 * fail with an internal "cache lookup failed for type
						 * 0", so skip the probe.
						 */
						if (OidIsValid(typeid) &&
							!can_coerce_type(1, &expr_typoid, &typeid, COERCION_ASSIGNMENT))
						{
							getTypeInputInfo(typeid, &infunc, &intypeioparam);
							(void) OidInputFunctionCall(infunc, str, intypeioparam, -1);
						}
					}
				}
			}

			if (bms_is_member(target_dno, expr->paramnos))
			{
				/*
				 * recheck if target_dno is really used on right side of
				 * assignment
				 */
				if (!plpgsql_check_vardno_is_used_for_reading(node, target_dno))
				{
					Bitmapset  *paramnos;

					/* create set without target_param */
					paramnos = bms_copy(expr->paramnos);
					paramnos = bms_del_member(paramnos, expr->target_param);
					cstate->used_variables = bms_add_members(cstate->used_variables, paramnos);

					bms_free(paramnos);
				}
				else
					cstate->used_variables = bms_add_members(cstate->used_variables,
															 expr->paramnos);
			}
			else
				cstate->used_variables = bms_add_members(cstate->used_variables,
														 expr->paramnos);

			if (node && IsA(node, SubscriptingRef))
				node = (Node *) ((SubscriptingRef *) node)->refassgnexpr;

			/* check implicit coercion */
			if (node && IsA(node, FuncExpr))
			{
				FuncExpr   *fexpr = (FuncExpr *) node;

				if (fexpr->funcformat == COERCE_IMPLICIT_CAST)
				{
					target_typoid = fexpr->funcresulttype;
					value_typoid = exprType(linitial(fexpr->args));
				}
			}
			else if (node && IsA(node, CoerceViaIO))
			{
				CoerceViaIO *cexpr = (CoerceViaIO *) node;

				if (cexpr->coerceformat == COERCE_IMPLICIT_CAST)
				{
					target_typoid = cexpr->resulttype;
					value_typoid = exprType((Node *) cexpr->arg);
				}
			}

			if (target_typoid != value_typoid)
			{
				StringInfoData str;

				initStringInfo(&str);
				appendStringInfo(&str, "cast \"%s\" value to \"%s\" type",
								 format_type_be(value_typoid),
								 format_type_be(target_typoid));

				/*
				 * accent warning when cast is without supported explicit
				 * casting
				 */
				if (!can_coerce_type(1, &value_typoid, &target_typoid, COERCION_EXPLICIT))
					plpgsql_check_put_error(cstate,
											ERRCODE_DATATYPE_MISMATCH, 0,
											"target type is different type than source type",
											str.data,
											"There are no possible explicit coercion between those types, possibly bug!",
											PLPGSQL_CHECK_WARNING_OTHERS,
											0, expr->query, local_err_text);
				else if (!can_coerce_type(1, &value_typoid, &target_typoid, COERCION_ASSIGNMENT))
					plpgsql_check_put_error(cstate,
											ERRCODE_DATATYPE_MISMATCH, 0,
											"target type is different type than source type",
											str.data,
											"The input expression type does not have an assignment cast to the target type.",
											PLPGSQL_CHECK_WARNING_OTHERS,
											0, expr->query, local_err_text);
				else
					plpgsql_check_put_error(cstate,
											ERRCODE_DATATYPE_MISMATCH, 0,
											"target type is different type than source type",
											str.data,
											"Hidden casting can be a performance issue.",
											PLPGSQL_CHECK_WARNING_PERFORMANCE,
											0, expr->query, local_err_text);

				pfree(str.data);
			}
		}
		else
			cstate->used_variables = bms_add_members(cstate->used_variables,
													 expr->paramnos);

		/*
		 * there is a possibility to call a plpgsql_pragma like default for
		 * some aux variable. When we detect this case, then we mark target
		 * variable as used variable.
		 */
		if (cstate->was_pragma && targetdno != -1)
			cstate->used_variables = bms_add_member(cstate->used_variables, targetdno);

		tupdesc = plpgsql_check_expr_get_desc(cstate, expr, use_element_type, expand, is_expression, &first_level_typoid);
		is_immutable_null = is_const_null_expr(cstate, expr);

		/* try to identify obsolete setting of refcursor's variables */
		if (cstate->cinfo->compatibility_warnings && targetdno != -1)
		{
			PLpgSQL_var *var = (PLpgSQL_var *) cstate->estate->datums[targetdno];

			if (var->dtype == PLPGSQL_DTYPE_VAR && var->datatype->typoid == REFCURSOROID)
			{
				Node	   *node = _plpgsql_check_expr_get_node(cstate, expr, false);
				bool		is_declare_cursor;
				bool		is_ok = true;

				is_declare_cursor = cstate->estate->err_stmt &&
					cstate->estate->err_stmt->cmd_type == PLPGSQL_STMT_BLOCK &&
					var->cursor_explicit_expr;

				if (node && IsA((Node *) node, Const))
				{
					/* only NULL constant argument is ok */
					if (!((Const *) node)->constisnull)
						is_ok = false;
				}
				else if (node && IsA((Node *) node, Param))
				{
					/* only variable of refcursor is ok */
					if (((Param *) node)->paramtype != REFCURSOROID)
						is_ok = false;
				}
				else
					is_ok = false;

				/*
				 * when the assignment is still ok, check an immutability of
				 * bound cursor
				 */
				if (is_ok && var->cursor_explicit_expr)
				{
					if (!is_immutable_null)
						is_ok = false;
				}

				/* Don't raise warnings for old DECLARE CURSOR AS stmts */
				if (!is_ok && !is_declare_cursor)
					plpgsql_check_put_error(cstate,
											0, 0,
											"obsolete setting of refcursor or cursor variable",
											"Internal name of cursor should not be specified by users.",
											NULL,
											PLPGSQL_CHECK_WARNING_COMPATIBILITY,
											0, NULL, NULL);
			}
		}

		/* try to detect safe variables */
		if (cstate->cinfo->security_warnings && targetdno != -1)
		{
			PLpgSQL_var *var = (PLpgSQL_var *) cstate->estate->datums[targetdno];

			if (var->dtype == PLPGSQL_DTYPE_VAR)
			{
				bool		typispreferred;
				char		typcategory;

				get_type_category_preferred(var->datatype->typoid, &typcategory, &typispreferred);
				if (typcategory == 'S')
				{
					bool		is_safe = false;

					/*
					 * When the target gets an element of an array (FOREACH),
					 * the check of the array expression says nothing about
					 * the content of the element.
					 */
					if (!use_element_type)
					{
						Node	   *node = _plpgsql_check_expr_get_node(cstate, expr, false);
						int			location;

						is_safe = !plpgsql_check_is_sql_injection_vulnerable(cstate, expr, node, &location);
					}

					if (is_safe)
						cstate->safe_variables = bms_add_member(cstate->safe_variables, targetdno);
					else
						cstate->safe_variables = bms_del_member(cstate->safe_variables, targetdno);
				}
			}
		}

		if (cstate->cinfo->constants_tracing && targetrow)
		{
			/*
			 * We cannot to cut constants with results now, but we have to
			 * reset all possible string constants saved in variables from row
			 * variable.
			 */
			free_string_constant(cstate, targetrow);
		}
		else if (cstate->cinfo->constants_tracing && targetdno != -1)
		{
			PLpgSQL_var *var = (PLpgSQL_var *) cstate->estate->datums[targetdno];

			/*
			 * Trace constants only when target is really scalar. The scalar
			 * types allows simple IO casting, but composites with different
			 * number of fields doesn't allow it. There are difference between
			 * PL/pgSQL assignment, that is not sensitive on different numbers
			 * of fields between composite target and composite source, and
			 * common composite casts (that doesn't allow to cast composites
			 * when source and target has different natts.
			 */
			if (var->dtype == PLPGSQL_DTYPE_VAR && var->datatype->ttype == PLPGSQL_TTYPE_SCALAR)
			{
				char	   *str;

				str = _plpgsql_check_expr_get_string(cstate, expr, NULL);

				/*
				 * We are not able take an element from an array string. We
				 * don't trace typid, so we are not able to do correct
				 * deserialization. It is necessary for correct casting to
				 * target element type, because simple IO casting can fail for
				 * common case numeric[] -> integer. So don't try to open this
				 * box now, and just invalidate str.
				 */
				if (use_element_type)
					str = NULL;

				if (str)
				{
					PLpgSQL_statements *top_stmts = cstate->top_stmts;
					MemoryContext oldcxt = MemoryContextSwitchTo(cstate->check_cxt);
					char	   *prev_val;

					if (!cstate->strconstvars)
						cstate->strconstvars = palloc0(sizeof(char *) * cstate->estate->ndatums);

					/*
					 * We need to do copy string first. There is an
					 * possibility to self reference, and then we need to
					 * first copy, and after that free.
					 */
					prev_val = cstate->strconstvars[targetdno];
					cstate->strconstvars[targetdno] = pstrdup(str);

					if (prev_val)
						pfree(prev_val);

					if (top_stmts)
						top_stmts->invalidate_strconstvars =
							bms_add_member(top_stmts->invalidate_strconstvars, targetdno);

					MemoryContextSwitchTo(oldcxt);
				}
				else
				{
					/* the assigned value is not constant, reset current */
					if (cstate->strconstvars && cstate->strconstvars[targetdno])
					{
						pfree(cstate->strconstvars[targetdno]);
						cstate->strconstvars[targetdno] = NULL;
					}
				}
			}
		}

		if (expected_typoid != InvalidOid && type_is_rowtype(expected_typoid) && first_level_typoid != InvalidOid)
		{
			/* simple error, scalar source to composite target */
			if (!type_is_rowtype(first_level_typoid) && !is_immutable_null)
			{
				plpgsql_check_put_error(cstate,
										ERRCODE_DATATYPE_MISMATCH, 0,
										"cannot assign scalar variable to composite target",
										NULL,
										NULL,
										PLPGSQL_CHECK_ERROR,
										0, NULL, local_err_text);

				goto no_other_check;
			}

			/* simple ok, target and source composite types are same */
			if (type_is_rowtype(first_level_typoid)
				&& first_level_typoid != RECORDOID && first_level_typoid == expected_typoid)
				goto no_other_check;
		}

		if (tupdesc)
		{
			if (targetrow != NULL || targetrec != NULL)
				plpgsql_check_assign_tupdesc_row_or_rec(cstate, targetrow, targetrec, tupdesc, is_immutable_null);

			if (targetdno != -1)
				plpgsql_check_assign_tupdesc_dno(cstate, targetdno, tupdesc, is_immutable_null);

			if (targetrow)
			{
				if (RowGetValidFields(targetrow) > TupleDescNVatts(tupdesc))
					plpgsql_check_put_error(cstate,
											0, 0,
											"too few attributes for target variables",
											"There are more target variables than output columns in query.",
											"Check target variables in SELECT INTO statement.",
											PLPGSQL_CHECK_WARNING_OTHERS,
											0, expr->query, local_err_text);
				else if (RowGetValidFields(targetrow) < TupleDescNVatts(tupdesc))
					plpgsql_check_put_error(cstate,
											0, 0,
											"too many attributes for target variables",
											"There are less target variables than output columns in query.",
											"Check target variables in SELECT INTO statement",
											PLPGSQL_CHECK_WARNING_OTHERS,
											0, expr->query, local_err_text);
			}
		}

no_other_check:
		if (tupdesc)
			ReleaseTupleDesc(tupdesc);

		if (free_local_err_text)
			pfree(local_err_text);

		expr->target_param = save_target_param;
		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		expr->target_param = save_target_param;

		MemoryContextSwitchTo(cstate->check_cxt);
		edata = CopyErrorData();

		postcheck_cstate_set(cstate, expr, NULL);

		FreeErrorData(edata);

		PG_RE_THROW();
	}
	PG_END_TRY();
}

/*
 * Check expression as rvalue - on right in assign statement. It is used for
 * only expression check too - when target is unknown.
 *
 */
void
plpgsql_check_expr_as_rvalue_with_parser_setup(PLpgSQL_checkstate *cstate,
											   PLpgSQL_expr *expr,
											   PLpgSQL_rec *targetrec,
											   PLpgSQL_row *targetrow,
											   int targetdno,
											   bool use_element_type,
											   bool is_expression,
											   ParserSetupHook parser_setup,
											   void *arg)
{
	ResourceOwner oldowner;
	MemoryContext oldCxt = CurrentMemoryContext;

	if (cstate->cinfo->fatal_errors)
	{
		/* without handling an exception inside subtransaction */
		plpgsql_check_expr_as_rvalue_with_parser_setup_fatal(cstate, expr,
															 targetrec, targetrow, targetdno,
															 use_element_type, is_expression,
															 parser_setup, arg);
		return;
	}

	/*
	 * This routine is used for almost all expressuins, and then the
	 * performance is important. Start subtransaction only when fatal_errors
	 * is false.
	 */
	oldowner = CurrentResourceOwner;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldCxt);

	PG_TRY();
	{
		plpgsql_check_expr_as_rvalue_with_parser_setup_fatal(cstate, expr,
															 targetrec, targetrow, targetdno,
															 use_element_type, is_expression,
															 parser_setup, arg);

		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldCxt);
		edata = CopyErrorData();
		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		plpgsql_check_put_error_edata(cstate, edata);
		FreeErrorData(edata);

		MemoryContextSwitchTo(oldCxt);
	}
	PG_END_TRY();
}

void
plpgsql_check_expr_as_rvalue(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr,
							 PLpgSQL_rec *targetrec, PLpgSQL_row *targetrow,
							 int targetdno, bool use_element_type, bool is_expression)
{
	plpgsql_check_expr_as_rvalue_with_parser_setup(cstate, expr,
												   targetrec, targetrow,
												   targetdno, use_element_type, is_expression,
												   NULL, NULL);
}

/*
 * Check a SQL statement, should not to return data
 *
 */
void
plpgsql_check_expr_as_sqlstmt_nodata(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	bool		returns_data;

	if (expr && plpgsql_check_expr_as_sqlstmt(cstate, expr, &returns_data))
	{
		if (returns_data)
			ereport(ERROR,
					(errcode(ERRCODE_SYNTAX_ERROR),
					 errmsg("query has no destination for result data")));
	}
}

/*
 * Check a SQL statement, should to return data
 *
 */
void
plpgsql_check_expr_as_sqlstmt_data(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	bool		returns_data;

	if (expr && plpgsql_check_expr_as_sqlstmt(cstate, expr, &returns_data))
	{
		if (!returns_data)
			ereport(ERROR,
					(errcode(ERRCODE_SYNTAX_ERROR),
					 errmsg("query does not return data")));
	}
}

/*
 * Check a SQL statement, can (not) return data. Returns true, when the expression
 * is valid, or false when not.
 *
 * The flag returns_data is true, when statement returns some data and we are able
 * to get tuple descriptor.
 *
 */
bool
plpgsql_check_expr_as_sqlstmt(PLpgSQL_checkstate *cstate,
							  PLpgSQL_expr *expr, bool *returns_data)
{
	ResourceOwner oldowner;
	MemoryContext oldCxt = CurrentMemoryContext;
	volatile bool result = true;

	*returns_data = false;

	if (!expr)
	{
		return true;
	}

	precheck_cstate_set(cstate, expr);

	oldowner = CurrentResourceOwner;
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(oldCxt);

	PG_TRY();
	{
		TupleDesc	tupdesc;

		prepare_plan(cstate, expr, 0, NULL, NULL, false);
		/* record all variables used by the query */
		cstate->used_variables = bms_add_members(cstate->used_variables, expr->paramnos);
		force_plan_checks(cstate, expr);

		tupdesc = plpgsql_check_expr_get_desc(cstate, expr, false, false, false, NULL);
		if (tupdesc)
		{
			*returns_data = true;
			ReleaseTupleDesc(tupdesc);
		}

		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, NULL);
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(oldCxt);
		edata = CopyErrorData();
		FlushErrorState();

		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldCxt);
		CurrentResourceOwner = oldowner;

		postcheck_cstate_set(cstate, expr, edata);

		result = false;

		/*
		 * If fatal_errors is true, we just propagate the error up to the
		 * highest level. Otherwise the error is appended to our current list
		 * of errors, and we continue checking.
		 */
		if (cstate->cinfo->fatal_errors)
			ReThrowError(edata);

		plpgsql_check_put_error_edata(cstate, edata);
		FreeErrorData(edata);

		MemoryContextSwitchTo(oldCxt);
	}
	PG_END_TRY();

	return result;
}

/*
 * Verify an assignment of 'expr' to 'target' with possible slices
 *
 * it is used in FOREACH ARRAY where SLICE change a target type
 *
 */
void
plpgsql_check_assignment_with_possible_slices(PLpgSQL_checkstate *cstate,
											  PLpgSQL_expr *expr,
											  PLpgSQL_rec *targetrec,
											  PLpgSQL_row *targetrow,
											  int targetdno,
											  bool use_element_type)
{
	bool		is_expression = (targetrec == NULL && targetrow == NULL);

	if (expr)
		plpgsql_check_expr_as_rvalue(cstate,
									 expr,
									 targetrec,
									 targetrow,
									 targetdno,
									 use_element_type,
									 is_expression);
}

/*
 * Verify a expression
 *
 */
void
plpgsql_check_expr(PLpgSQL_checkstate *cstate, PLpgSQL_expr *expr)
{
	if (expr)
		plpgsql_check_expr_as_rvalue(cstate,
									 expr,
									 NULL,
									 NULL,
									 -1,
									 false,
									 true);
}

/*
 * Verify an assignment of 'expr' to 'target'
 *
 */
void
plpgsql_check_assignment(PLpgSQL_checkstate *cstate,
						 PLpgSQL_expr *expr,
						 PLpgSQL_rec *targetrec,
						 PLpgSQL_row *targetrow,
						 int targetdno)
{
	bool		is_expression = (targetrec == NULL && targetrow == NULL);

	plpgsql_check_expr_as_rvalue(cstate,
								 expr,
								 targetrec,
								 targetrow,
								 targetdno,
								 false,
								 is_expression);
}


void
plpgsql_check_assignment_to_variable_with_parser_setup(PLpgSQL_checkstate *cstate,
													   PLpgSQL_expr *expr,
													   PLpgSQL_variable *targetvar,
													   int targetdno,
													   ParserSetupHook parser_setup,
													   void *arg)
{
	if (targetvar != NULL)
	{
		if (targetvar->dtype == PLPGSQL_DTYPE_ROW)
			plpgsql_check_expr_as_rvalue_with_parser_setup(cstate,
														   expr,
														   NULL,
														   (PLpgSQL_row *) targetvar,
														   targetdno,
														   false,
														   false,
														   parser_setup,
														   arg);

		else if (targetvar->dtype == PLPGSQL_DTYPE_REC)
			plpgsql_check_expr_as_rvalue_with_parser_setup(cstate,
														   expr,
														   (PLpgSQL_rec *) targetvar,
														   NULL,
														   targetdno,
														   false,
														   false,
														   parser_setup,
														   arg);

		else
			elog(ERROR, "unsupported target variable type");
	}
	else
		plpgsql_check_expr_as_rvalue_with_parser_setup(cstate,
													   expr,
													   NULL,
													   NULL,
													   targetdno,
													   false,
													   true,
													   parser_setup,
													   arg);
}

void
plpgsql_check_assignment_to_variable(PLpgSQL_checkstate *cstate,
									 PLpgSQL_expr *expr,
									 PLpgSQL_variable *targetvar,
									 int targetdno)
{
	plpgsql_check_assignment_to_variable_with_parser_setup(cstate, expr,
														   targetvar, targetdno,
														   NULL, NULL);
}

/*
 * row->nfields can count dropped columns. When this behave can raise
 * false alarms, we should to count fields more precisely.
 */
static int
RowGetValidFields(PLpgSQL_row *row)
{
	int			i;
	int			result = 0;

	for (i = 0; i < row->nfields; i++)
	{
		if (row->varnos[i] != -1)
			result += 1;
	}

	return result;
}

/*
 * returns number of valid fields
 */
static int
TupleDescNVatts(TupleDesc tupdesc)
{
	int			natts = 0;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
	{
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			natts += 1;
	}

	return natts;
}
