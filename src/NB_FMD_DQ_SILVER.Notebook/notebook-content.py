# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse_name": "",
# META       "default_lakehouse_workspace_id": ""
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## Silver data quality validation
# 
# Data quality rules for the Silver layer are configured in the metadata table
# `integration.SilverLayerDataQualityRule` (register them with `integration.sp_UpsertSilverDataQualityRule`).
# 
# | Column | Description |
# |---|---|
# | RuleName | Unique name of the rule per Silver entity |
# | RuleType | `not_null`, `unique`, `range`, `regex`, `accepted_values`, `length`, `custom_expression`, `row_count` |
# | Columns | Semicolon separated list of columns (not used by `custom_expression` and `row_count`) |
# | Parameters | JSON with rule specific parameters |
# | Severity | `Warn` (log only), `Quarantine` (move failing rows to `<table>_DQ_Quarantine`), `Fail` (stop the load) |
# 
# Parameters per rule type:
# 
# - `not_null`: none
# - `unique`: none (the combination of the columns must be unique)
# - `range`: `{"min": 0, "max": 100}` (either is optional, nulls are ignored)
# - `regex`: `{"pattern": "^[A-Z]{3}[0-9]{4}$"}`
# - `accepted_values`: `{"values": ["A", "B"]}`
# - `length`: `{"min": 1, "max": 10}`
# - `custom_expression`: `{"expression": "Amount > 0 AND Currency IS NOT NULL"}` (Spark SQL, describes a VALID row)
# - `row_count`: `{"min": 1, "max": 1000000}` (table level, `Quarantine` behaves as `Fail`)
# 
# Example:
# ```sql
# EXEC [integration].[sp_UpsertSilverDataQualityRule]
#      @SilverLayerEntityId = 1, @RuleName = 'CustomerId not null', @RuleType = 'not_null',
#      @Columns = 'CustomerId', @Severity = 'Quarantine';
# ```

# CELL ********************

import json
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from functools import reduce


def _dq_parse_parameters(rule):
    params = rule.get("Parameters")
    if params is None or (isinstance(params, str) and not params.strip()):
        return {}
    if isinstance(params, str):
        params = json.loads(params)
    if not isinstance(params, dict):
        raise TypeError(f"Parameters of rule '{rule.get('RuleName')}' must be a JSON object.")
    return params


def _dq_columns(rule, df):
    raw = rule.get("Columns") or ""
    columns = [c.strip() for c in raw.split(";") if c.strip()]
    missing = [c for c in columns if c not in df.columns]
    if missing:
        raise ValueError(f"Rule '{rule.get('RuleName')}': columns not found in dataframe: {missing}")
    return columns


def _dq_any(conditions):
    return reduce(lambda a, b: a | b, conditions)


def _dq_row_violation(df, rule):
    """Returns a boolean Column that is True when a row violates the rule (row level rules only)."""
    rule_type = rule["RuleType"]
    params = _dq_parse_parameters(rule)

    if rule_type == "custom_expression":
        expression = params.get("expression")
        if not expression:
            raise ValueError(f"Rule '{rule['RuleName']}': parameter 'expression' is required.")
        return ~F.coalesce(F.expr(expression), F.lit(False))

    columns = _dq_columns(rule, df)
    if not columns:
        raise ValueError(f"Rule '{rule['RuleName']}': 'Columns' is required for rule type '{rule_type}'.")

    if rule_type == "not_null":
        return _dq_any([F.col(c).isNull() for c in columns])

    if rule_type == "unique":
        window = Window.partitionBy(*[F.col(c) for c in columns])
        return F.count(F.lit(1)).over(window) > 1

    if rule_type == "range":
        low, high = params.get("min"), params.get("max")
        if low is None and high is None:
            raise ValueError(f"Rule '{rule['RuleName']}': parameter 'min' and/or 'max' is required.")
        conditions = []
        for c in columns:
            violation = F.lit(False)
            if low is not None:
                violation = violation | (F.col(c) < F.lit(low))
            if high is not None:
                violation = violation | (F.col(c) > F.lit(high))
            conditions.append(F.col(c).isNotNull() & violation)
        return _dq_any(conditions)

    if rule_type == "regex":
        pattern = params.get("pattern")
        if not pattern:
            raise ValueError(f"Rule '{rule['RuleName']}': parameter 'pattern' is required.")
        return _dq_any([F.col(c).isNotNull() & ~F.col(c).cast("string").rlike(pattern) for c in columns])

    if rule_type == "accepted_values":
        values = params.get("values")
        if not isinstance(values, list) or not values:
            raise ValueError(f"Rule '{rule['RuleName']}': parameter 'values' must be a non-empty list.")
        # Compare as strings so the list type never has to match the column type (for example a BOOLEAN column).
        allowed = [str(v).lower() if isinstance(v, bool) else str(v) for v in values]
        return _dq_any([F.col(c).isNotNull() & ~F.col(c).cast("string").isin(allowed) for c in columns])

    if rule_type == "length":
        low, high = params.get("min"), params.get("max")
        if low is None and high is None:
            raise ValueError(f"Rule '{rule['RuleName']}': parameter 'min' and/or 'max' is required.")
        conditions = []
        for c in columns:
            size = F.length(F.col(c).cast("string"))
            violation = F.lit(False)
            if low is not None:
                violation = violation | (size < F.lit(low))
            if high is not None:
                violation = violation | (size > F.lit(high))
            conditions.append(F.col(c).isNotNull() & violation)
        return _dq_any(conditions)

    raise ValueError(f"Rule '{rule['RuleName']}': unsupported RuleType '{rule_type}'.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def _dq_result(rule, total_rows, failed_rows):
    severity = rule["Severity"]
    if failed_rows == 0:
        status = "Passed"
    elif severity == "Fail":
        status = "Failed"
    elif severity == "Quarantine":
        status = "Quarantined"
    else:
        status = "Warned"
    return {
        "rule": rule,
        "total_rows": int(total_rows),
        "failed_rows": int(failed_rows),
        "status": status,
        "details": None,
    }


def run_data_quality_rules(df: DataFrame, rules):
    """
    Evaluates the data quality rules on df.

    Returns (clean_df, quarantine_df, results):
      - clean_df: rows without Quarantine violations
      - quarantine_df: rows violating a Quarantine rule (with DQ_FailedRules), or None
      - results: one dict per rule (rule, total_rows, failed_rows, status, details)
    A 'Fail' severity violation does not raise here; the caller decides after logging.
    """
    rules = rules or []
    if not rules:
        return df, None, []

    row_rules = [r for r in rules if r["RuleType"] != "row_count"]
    table_rules = [r for r in rules if r["RuleType"] == "row_count"]

    flagged = df
    flag_columns = {}
    for rule in row_rules:
        flag = f"__dq_{rule['DataQualityRuleId']}"
        flagged = flagged.withColumn(flag, _dq_row_violation(df, rule))
        flag_columns[rule["DataQualityRuleId"]] = flag
    flagged = flagged.persist()

    try:
        aggregates = [F.count(F.lit(1)).alias("__total")] + [
            F.sum(F.when(F.col(flag), 1).otherwise(0)).alias(flag) for flag in flag_columns.values()
        ]
        counts = flagged.agg(*aggregates).collect()[0].asDict()
        total_rows = counts["__total"] or 0

        results = []
        for rule in row_rules:
            failed = counts[flag_columns[rule["DataQualityRuleId"]]] or 0
            results.append(_dq_result(rule, total_rows, failed))

        for rule in table_rules:
            params = _dq_parse_parameters(rule)
            low, high = params.get("min"), params.get("max")
            if low is None and high is None:
                raise ValueError(f"Rule '{rule['RuleName']}': parameter 'min' and/or 'max' is required.")
            breached = (low is not None and total_rows < low) or (high is not None and total_rows > high)
            result = _dq_result(rule, total_rows, 1 if breached else 0)
            result["details"] = f"RowCount={total_rows}, min={low}, max={high}"
            if breached and rule["Severity"] == "Quarantine":
                result["status"] = "Failed"
            results.append(result)

        quarantine_flags = [
            (rule["RuleName"], flag_columns[rule["DataQualityRuleId"]])
            for rule in row_rules
            if rule["Severity"] == "Quarantine"
        ]

        if not quarantine_flags:
            return flagged.drop(*flag_columns.values()).localCheckpoint(), None, results

        any_quarantine = _dq_any([F.col(flag) for _, flag in quarantine_flags])
        failed_rules = F.concat_ws("; ", *[F.when(F.col(flag), F.lit(name)) for name, flag in quarantine_flags])

        # Checkpoint so the results stay valid after the persisted dataframe is released.
        clean = flagged.where(~any_quarantine).drop(*flag_columns.values()).localCheckpoint()
        quarantine = (
            flagged.where(any_quarantine)
            .withColumn("DQ_FailedRules", failed_rules)
            .withColumn("DQ_QuarantinedDate", F.current_timestamp())
            .drop(*flag_columns.values())
            .localCheckpoint()
        )
        return clean, quarantine, results
    finally:
        flagged.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def log_data_quality_results(results, execute_fn, sp_name, driver, connstring, database, **context):
    """Writes one audit row per rule to logging.DataQualityExecution (best effort per rule)."""
    for result in results:
        rule = result["rule"]
        try:
            execute_fn(
                sp_name, driver, connstring, database,
                DataQualityRuleId=rule["DataQualityRuleId"],
                RuleName=rule["RuleName"],
                RuleType=rule["RuleType"],
                Severity=rule["Severity"],
                TotalRows=result["total_rows"],
                FailedRows=result["failed_rows"],
                Status=result["status"],
                Details=(result["details"] or "")[:8000] or None,
                **context,
            )
        except Exception as audit_error:
            print(f"Data quality audit logging failed for rule '{rule['RuleName']}': {audit_error}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
