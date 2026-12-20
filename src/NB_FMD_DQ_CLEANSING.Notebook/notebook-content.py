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

# ## Data cleansing functions
# 
# It is possible to perform cleansing functions on incoming data. For example, converting all text in a column to uppercase. This can be achieved by defining cleansing rules for a table. The cleansing_rules contains a piece of JSON as shown below. This is an array of one or more functions that need to be called.
# 
# - function: name of the function
# - columns: semi-colon separated list of columns to which the function should be applied
# - parameters: JSON string with the different parameters and their values
# 
# Example:
# 
# ```
# [
#    {"function": "to_upper",
#     "columns": "TransactionTypeName"}, 
#    {"function": "custom_function_with_params",
#     "columns": "TransactionTypeName;LastEditedBy",
#     "parameters": {"param1" : "abc", "param2" : "123"}}
# ]
# ```
# More info https://fmd-framework-documentation.vercel.app/docs/reference/data-cleansing
# 
# 
# ## Custom functions
# Custom functions can be added in a separate notebook NB_FMD_CUSTOM_DQ_CLEANSING.
# Each function must be registered to be callable from cleansing rules:
# ```
# def my_custom_function(df, columns, args):
#     print(args['<custom parameter name>']) # use of custom parameters
#     for column in columns: # apply function foreach column
#         df = df.<custom logic>
#     return df # always return dataframe
# register_cleansing_function("my_custom_function", my_custom_function)
# ```
# 


# CELL ********************

# Registry of allowed cleansing functions.
# Built-in functions are registered below; custom functions from
# NB_FMD_CUSTOM_DQ_CLEANSING can register themselves via register_cleansing_function().
_CLEANSING_FUNCTION_REGISTRY = {}

def register_cleansing_function(name, func, overwrite=False):
    """Register a cleansing function by name so it can be invoked from metadata rules."""
    if not isinstance(name, str):
        raise TypeError("Cleansing function name must be a string.")

    normalized_name = name.strip()
    if not normalized_name:
        raise ValueError("Cleansing function name must be a non-empty string.")

    if not callable(func):
        raise TypeError(
            f"Cleansing function '{normalized_name}' must be callable."
        )

    if not overwrite and normalized_name in _CLEANSING_FUNCTION_REGISTRY:
        raise ValueError(
            f"Cleansing function '{normalized_name}' is already registered. "
            "Pass overwrite=True to replace the existing registration."
        )

    _CLEANSING_FUNCTION_REGISTRY[normalized_name] = func

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run NB_FMD_CUSTOM_DQ_CLEANSING

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def dynamic_call_cleansing_function(df: DataFrame,
        func_name: str, 
        columns: str, 
        *args, 
        **kwargs):

    func = _CLEANSING_FUNCTION_REGISTRY.get(func_name)

    if func:
        try:
            return func(df, columns, *args, **kwargs)
        except Exception as e:
            raise ValueError(f"Function '{func_name}' failed with Error: {e}") from e
    else:
        available_functions = sorted(_CLEANSING_FUNCTION_REGISTRY.keys())
        available_message = (
            f"Available functions: {', '.join(available_functions)}"
            if available_functions
            else "No functions registered."
        )
        raise ValueError(
            f"Function '{func_name}' is not a registered cleansing function. "
            f"{available_message}"
        )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def normalize_cleansing_rules(cleansing_rules):
    if cleansing_rules is None:
        return []

    # JSON string → Python object
    if isinstance(cleansing_rules, str):
        cleansing_rules = cleansing_rules.strip()
        if not cleansing_rules:
            return []
        cleansing_rules = json.loads(cleansing_rules)

    # Single dict → wrap in list
    if isinstance(cleansing_rules, dict):
        cleansing_rules = [cleansing_rules]

    if not isinstance(cleansing_rules, list):
        raise TypeError(
            f"cleansing_rules must be a list of dicts, got {type(cleansing_rules).__name__}"
        )

    for i, rule in enumerate(cleansing_rules):
        if not isinstance(rule, dict):
            raise TypeError(
                f"Rule at index {i} is not a dict (got {type(rule).__name__})"
            )

    return cleansing_rules

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

class CleansingMeasurementUnsupported(Exception):
    pass


class CleansingMeasurementConfigurationError(Exception):
    pass


def _cleansing_observability_enabled(value):
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes")
    return bool(value)


def _parse_cleansing_validation_rules(raw):
    import json

    if raw is None or raw == "":
        return []
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, list):
        raise CleansingMeasurementConfigurationError("ValidationRules must be a JSON array.")
    return json.loads(json.dumps(raw))


def _resolve_cleansing_validation_rules(observability, ordinal, validation_rule_library):
    import json

    associations = _parse_cleansing_validation_rules(observability.get("ValidationRules"))
    matches = [item for item in associations if isinstance(item, dict) and item.get("ordinal") == ordinal]
    if len(associations) and any(not isinstance(item, dict) or not isinstance(item.get("ordinal"), int)
                                 for item in associations):
        raise CleansingMeasurementConfigurationError(
            "Every ValidationRules association must contain an integer ordinal."
        )
    if len(matches) > 1:
        raise CleansingMeasurementConfigurationError(
            f"ValidationRules contains duplicate associations for ordinal {ordinal}."
        )
    if not matches:
        return []

    rules = matches[0].get("rules")
    if not isinstance(rules, list):
        raise CleansingMeasurementConfigurationError(
            f"ValidationRules association {ordinal} must contain a rules array."
        )

    library = validation_rule_library or []
    by_id = {int(rule["DataQualityRuleId"]): rule for rule in library
             if isinstance(rule, dict) and rule.get("DataQualityRuleId") is not None}
    resolved = []
    for item in rules:
        if not isinstance(item, dict):
            raise CleansingMeasurementConfigurationError(
                f"ValidationRules association {ordinal} contains a non-object rule."
            )
        if item.get("DataQualityRuleId") is not None:
            try:
                rule_id = int(item["DataQualityRuleId"])
            except (TypeError, ValueError) as error:
                raise CleansingMeasurementConfigurationError(
                    f"Invalid DataQualityRuleId in association {ordinal}."
                ) from error
            if rule_id not in by_id:
                raise CleansingMeasurementConfigurationError(
                    f"DataQualityRuleId {rule_id} associated with ordinal {ordinal} is unavailable."
                )
            resolved.append(json.loads(json.dumps(by_id[rule_id])))
        else:
            required = ("RuleName", "RuleType")
            missing = [name for name in required if not item.get(name)]
            if missing:
                raise CleansingMeasurementConfigurationError(
                    f"Inline validation rule in association {ordinal} is missing {missing}."
                )
            resolved.append(json.loads(json.dumps(item)))
    return resolved


def _cleansing_key_columns(observability):
    raw = observability.get("PrimaryKeys")
    if raw is None:
        return []
    if isinstance(raw, (list, tuple)):
        return [str(column).strip() for column in raw if str(column).strip()]
    import re
    return [column.strip() for column in re.split(r"[,;:]", str(raw)) if column.strip()]


def _cleansing_measurement(before_df, after_df, configured_columns, key_columns,
                           validation_rules, validation_evaluator):
    """Measure exact per-rule outcomes on one stable, uniquely keyed population."""
    from functools import reduce
    from pyspark.sql import functions as F

    configured_columns = list(dict.fromkeys(configured_columns))
    key_columns = list(dict.fromkeys(key_columns))
    if not configured_columns:
        raise CleansingMeasurementUnsupported(
            "No configured columns are available for affected-record comparison."
        )
    if not key_columns:
        raise CleansingMeasurementUnsupported("No stable record keys are configured.")
    before_types = {field.name: field.dataType.simpleString() for field in before_df.schema.fields}
    after_types = {field.name: field.dataType.simpleString() for field in after_df.schema.fields}
    if any(column not in before_df.columns for column in key_columns):
        raise CleansingMeasurementUnsupported(
            f"Before population is missing configured record keys: "
            f"{[c for c in key_columns if c not in before_df.columns]}"
        )
    if any(column not in after_df.columns for column in key_columns):
        raise CleansingMeasurementUnsupported(
            "Cleansing changed the output schema by dropping a configured record key."
        )
    changed_key_types = [
        column for column in key_columns
        if before_types.get(column) != after_types.get(column)
    ]
    if changed_key_types:
        raise CleansingMeasurementUnsupported(
            f"Cleansing changed stable record key types: {changed_key_types}."
        )
    if any(column not in before_df.columns or column not in after_df.columns
           for column in configured_columns):
        raise CleansingMeasurementUnsupported(
            "Configured columns are not present in both populations."
        )

    for rule in validation_rules:
        if rule.get("RuleType") == "row_count":
            raise CleansingMeasurementUnsupported(
                f"Validation rule '{rule.get('RuleName')}' is table-level and cannot "
                "produce per-record cleansing outcomes."
            )
        if rule.get("RuleType") not in (
                "not_null", "unique", "range", "regex",
                "accepted_values", "length", "custom_expression"):
            raise CleansingMeasurementUnsupported(
                f"Validation rule '{rule.get('RuleName')}' uses unsupported "
                f"RuleType '{rule.get('RuleType')}'."
            )
    if validation_rules and not callable(validation_evaluator):
        raise CleansingMeasurementUnsupported(
            "No compatible row-level validation evaluator was supplied."
        )

    same_frame = before_df is after_df
    before_df = before_df.persist()
    if not same_frame:
        after_df = after_df.persist()
    try:
        null_key = reduce(lambda left, right: left | right,
                          [F.col(column).isNull() for column in key_columns])
        before_count = int(before_df.count())
        after_count = int(after_df.count())
        if (before_df.filter(null_key).limit(1).count()
                or after_df.filter(null_key).limit(1).count()):
            raise CleansingMeasurementUnsupported(
                "Stable record keys must be non-null before and after cleansing."
            )
        if (before_df.groupBy(*key_columns).count().filter(F.col("count") > 1).limit(1).count()
                or after_df.groupBy(*key_columns).count().filter(F.col("count") > 1).limit(1).count()):
            raise CleansingMeasurementUnsupported(
                "Stable record keys must be unique before and after cleansing."
            )
        if before_count != after_count:
            raise CleansingMeasurementUnsupported(
                "Cleansing changed record cardinality; the same population cannot be paired."
            )
        if (before_df.select(*key_columns).exceptAll(after_df.select(*key_columns)).limit(1).count()
                or after_df.select(*key_columns).exceptAll(
                    before_df.select(*key_columns)).limit(1).count()):
            raise CleansingMeasurementUnsupported(
                "Cleansing changed configured record keys; the same population cannot be paired."
            )

        before_values = {}
        after_values = {}
        for index, column in enumerate(configured_columns):
            before_values[column] = f"__fmd_before_{index}"
            after_values[column] = f"__fmd_after_{index}"
        reserved = set(before_values.values()) | set(after_values.values())
        reserved.update(f"__fmd_validation_before_{index}" for index in range(len(validation_rules)))
        reserved.update(f"__fmd_validation_after_{index}" for index in range(len(validation_rules)))
        if reserved.intersection(before_df.columns) or reserved.intersection(after_df.columns):
            raise CleansingMeasurementUnsupported(
                "Input schema conflicts with reserved cleansing measurement columns."
            )

        before_evaluated = before_df
        after_evaluated = after_df
        before_flags = []
        after_flags = []
        for index, rule in enumerate(validation_rules):
            before_flag = f"__fmd_validation_before_{index}"
            after_flag = f"__fmd_validation_after_{index}"
            before_evaluated = before_evaluated.withColumn(
                before_flag, validation_evaluator(before_df, rule))
            after_evaluated = after_evaluated.withColumn(
                after_flag, validation_evaluator(after_df, rule))
            before_flags.append(before_flag)
            after_flags.append(after_flag)

        before_projection = before_evaluated.select(
            *key_columns,
            *[F.col(column).alias(before_values[column]) for column in configured_columns],
            *before_flags,
        )
        after_projection = after_evaluated.select(
            *key_columns,
            *[F.col(column).alias(after_values[column]) for column in configured_columns],
            *after_flags,
        )
        paired = before_projection.join(after_projection, key_columns, "inner")
        affected_conditions = []
        for column in configured_columns:
            if before_types[column] != after_types[column]:
                affected_conditions.append(F.lit(True))
            else:
                affected_conditions.append(
                    ~F.col(before_values[column]).eqNullSafe(F.col(after_values[column])))
        affected = reduce(lambda left, right: left | right, affected_conditions)
        before_failed = (
            reduce(lambda left, right: left | right, [F.col(flag) for flag in before_flags])
            if before_flags else F.lit(False)
        )
        after_failed = (
            reduce(lambda left, right: left | right, [F.col(flag) for flag in after_flags])
            if after_flags else F.lit(False)
        )

        aggregate = paired.agg(
            F.coalesce(F.sum(F.when(affected, 1).otherwise(0)), F.lit(0)).alias("affected"),
            F.coalesce(F.sum(F.when(before_failed, 1).otherwise(0)), F.lit(0)).alias("before_failed"),
            F.coalesce(F.sum(F.when(after_failed, 1).otherwise(0)), F.lit(0)).alias("after_failed"),
            F.coalesce(F.sum(F.when(affected & ~after_failed, 1).otherwise(0)),
                       F.lit(0)).alias("corrected"),
        ).collect()[0]

        associated = bool(validation_rules)
        return {
            "MeasurementStatus": "Measured",
            "MeasurementDetails": "Exact before/after comparison on the same non-null unique-key population.",
            "RecordsEvaluated": before_count,
            "AffectedRecords": int(aggregate["affected"]),
            "CorrectedRecords": int(aggregate["corrected"]) if associated else None,
            "UnresolvedRecords": int(aggregate["after_failed"]) if associated else None,
            "FailedRecordsBefore": int(aggregate["before_failed"]) if associated else None,
            "FailedRecordsAfter": int(aggregate["after_failed"]) if associated else None,
        }
    finally:
        if not same_frame:
            after_df.unpersist()
        before_df.unpersist()


def handle_cleansing_functions(df: DataFrame, cleansing_rules, audit_fn=None,
                               observability=None, validation_rule_library=None,
                               validation_evaluator=None, **audit_context):
    """Apply rules in order and optionally materialize opt-in exact measurements."""
    import hashlib
    import json
    from time import perf_counter

    def audit(rule, ordinal, status, started, error=None, snapshot=None,
              duration_ms=None, measurement=None, resolved_validation_rules=None,
              measurement_configuration=None):
        if audit_fn is None:
            return
        if duration_ms is None:
            duration_ms = int((perf_counter() - started) * 1000)
        try:
            if snapshot is None:
                snapshot = json.dumps(rule, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
            configured = json.loads(snapshot)
            parameters = configured.get("parameters") if isinstance(configured, dict) else None
            function = configured.get("function") if isinstance(configured, dict) else None
            columns = configured.get("columns") if isinstance(configured, dict) else None
            measurement_enabled = _cleansing_observability_enabled(
                (observability or {}).get(
                    "ObservabilityEnabled", (observability or {}).get("Enabled", False)))
            measurement = measurement or {
                "MeasurementStatus": "Error" if measurement_enabled else "NotEnabled",
                "MeasurementDetails": None,
                "RecordsEvaluated": None,
                "AffectedRecords": None,
                "CorrectedRecords": None,
                "UnresolvedRecords": None,
                "FailedRecordsBefore": None,
                "FailedRecordsAfter": None,
            }
            audit_fn(
                **audit_context,
                RuleOrdinal=ordinal,
                ConfigurationHash=hashlib.sha256(snapshot.encode("utf-8")).hexdigest(),
                RuleJson=snapshot,
                FunctionName=str(function)[:200] if function is not None else None,
                ConfiguredColumns=columns if isinstance(columns, str) else None,
                Parameters=json.dumps(parameters, sort_keys=True, ensure_ascii=True),
                Status=status,
                DurationMs=duration_ms,
                Details=str(error)[:8000] if error is not None else None,
                DomainName=(observability or {}).get("DomainName"),
                MeasurementStatus=measurement.get("MeasurementStatus", "NotEnabled"),
                MeasurementDetails=measurement.get("MeasurementDetails"),
                RecordsEvaluated=measurement.get("RecordsEvaluated"),
                AffectedRecords=measurement.get("AffectedRecords"),
                CorrectedRecords=measurement.get("CorrectedRecords"),
                UnresolvedRecords=measurement.get("UnresolvedRecords"),
                FailedRecordsBefore=measurement.get("FailedRecordsBefore"),
                FailedRecordsAfter=measurement.get("FailedRecordsAfter"),
                ValidationRules=json.dumps(
                    resolved_validation_rules or [],
                    sort_keys=True, ensure_ascii=True, separators=(",", ":")),
                MeasurementConfiguration=json.dumps(
                    measurement_configuration or {"enabled": False},
                    sort_keys=True, ensure_ascii=True, separators=(",", ":")),
            )
        except Exception as audit_error:
            message = f"Cleansing audit logging failed for rule {ordinal}: {audit_error}"
            if error is None:
                raise RuntimeError(message) from audit_error
            print(message)
            error.add_note(message)

    started = perf_counter()
    try:
        rules = normalize_cleansing_rules(cleansing_rules)
    except (TypeError, ValueError) as error:
        audit(cleansing_rules, 0, "Error", started, error)
        raise

    observability = json.loads(json.dumps(observability or {}))
    measurement_enabled = _cleansing_observability_enabled(
        observability.get("ObservabilityEnabled", observability.get("Enabled", False)))
    raw_validation_rules = observability.get("ValidationRules", [])
    measurement_configuration = {
        "enabled": measurement_enabled,
        "domain": observability.get("DomainName"),
        "primaryKeys": _cleansing_key_columns(observability),
        "validationRules": raw_validation_rules if measurement_enabled else [],
    }

    for ordinal, rule in enumerate(rules, start=1):
        started = perf_counter()
        snapshot = None
        invocation_duration_ms = None
        resolved_validation_rules = []
        try:
            if audit_fn is not None:
                snapshot = json.dumps(rule, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
            function = rule.get("function")
            if not isinstance(function, str) or not function.strip():
                raise ValueError(f"'function' must be a non-empty string in rule {ordinal}.")
            parameters = rule.get("parameters")
            if parameters is None:
                parameters = {}
            elif not isinstance(parameters, dict):
                raise TypeError(
                    f"'parameters' must be a dict for function '{function}' (got {type(parameters).__name__})"
                )
            columns_raw = rule.get("columns")
            if columns_raw is not None and not isinstance(columns_raw, str):
                raise TypeError(f"'columns' must be a semicolon-separated string for function '{function}'.")
            columns = [c.strip() for c in (columns_raw or "").split(";") if c.strip()]
            if measurement_enabled:
                resolved_validation_rules = _resolve_cleansing_validation_rules(
                    observability, ordinal, validation_rule_library)
                before_df = df.localCheckpoint(eager=True)
            else:
                before_df = df
            started = perf_counter()
            result = dynamic_call_cleansing_function(before_df, function, columns, parameters)
            invocation_duration_ms = int((perf_counter() - started) * 1000)
            if not isinstance(result, DataFrame):
                raise TypeError(f"Function '{function}' must return a DataFrame.")
        except Exception as error:
            audit(
                rule, ordinal, "Error", started, error, snapshot,
                invocation_duration_ms,
                {"MeasurementStatus": "Error" if measurement_enabled else "NotEnabled",
                 "MeasurementDetails": str(error)[:8000],
                 "RecordsEvaluated": None, "AffectedRecords": None,
                 "CorrectedRecords": None, "UnresolvedRecords": None,
                 "FailedRecordsBefore": None, "FailedRecordsAfter": None},
                resolved_validation_rules, measurement_configuration)
            raise
        measurement = {
            "MeasurementStatus": "NotEnabled",
            "MeasurementDetails": None,
            "RecordsEvaluated": None,
            "AffectedRecords": None,
            "CorrectedRecords": None,
            "UnresolvedRecords": None,
            "FailedRecordsBefore": None,
            "FailedRecordsAfter": None,
        }
        if measurement_enabled:
            try:
                measurement = _cleansing_measurement(
                    before_df, result, columns, _cleansing_key_columns(observability),
                    resolved_validation_rules, validation_evaluator)
            except CleansingMeasurementUnsupported as error:
                measurement["MeasurementStatus"] = "Unsupported"
                measurement["MeasurementDetails"] = str(error)
            except Exception as error:
                measurement["MeasurementStatus"] = "Error"
                measurement["MeasurementDetails"] = str(error)[:8000]
                audit(
                    rule, ordinal, "Applied", started, error, snapshot,
                    invocation_duration_ms, measurement,
                    resolved_validation_rules, measurement_configuration)
                raise
        audit(
            rule, ordinal, "Applied", started, snapshot=snapshot,
            duration_ms=invocation_duration_ms, measurement=measurement,
            resolved_validation_rules=resolved_validation_rules,
            measurement_configuration=measurement_configuration)
        df = result

    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# # Cleansing functions
# 


# CELL ********************

from pyspark.sql.functions import col, trim, regexp_replace, lower, upper, initcap, when, length, lit, coalesce,to_date, to_timestamp, when
from pyspark.sql import DataFrame

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def normalize_text(df: DataFrame, columns, args):
    """
    Args (all optional in args dict):
      - case: one of {'lower','upper','title', None}  (default: None)
      - collapse_spaces: bool (default: True)
      - empty_as_null: bool (default: True)
    """
    case = args.get('case', None)
    collapse_spaces = args.get('collapse_spaces', True)
    empty_as_null = args.get('empty_as_null', True)

    for c in columns:
        expr = trim(col(c))
        if collapse_spaces:
            # Replace 2+ spaces with a single space
            expr = regexp_replace(expr, r"\s{2,}", " ")
        if case == 'lower':
            expr = lower(expr)
        elif case == 'upper':
            expr = upper(expr)
        elif case == 'title':
            expr = initcap(expr)

        if empty_as_null:
            expr = when(length(expr) == 0, lit(None)).otherwise(expr)

        df = df.withColumn(c, expr)
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def fill_nulls(df: DataFrame, columns, args):
    """
    Args:
      - defaults: dict[str, any]   -> per-column default values
      - default_string: str or None
      - default_numeric: int/float or None
      - default_date: date string in 'yyyy-MM-dd' or None
    """
    defaults = args.get('defaults', {}) or {}
    default_string = args.get('default_string', None)
    default_numeric = args.get('default_numeric', None)
    default_date = args.get('default_date', None)

    for c in columns:
        if c in defaults:
            df = df.withColumn(c, coalesce(col(c), lit(defaults[c])))
        else:
            dtype = [f.dataType for f in df.schema.fields if f.name == c]
            dtype = dtype[0] if dtype else None
            if dtype is None:
                continue

            if default_string is not None and dtype.simpleString().startswith('string'):
                df = df.withColumn(c, coalesce(col(c), lit(default_string)))
            elif default_numeric is not None and dtype.simpleString() in ('int', 'bigint', 'double', 'float', 'decimal'):
                df = df.withColumn(c, coalesce(col(c), lit(default_numeric)))
            elif default_date is not None and dtype.simpleString() in ('date',):
                df = df.withColumn(c, coalesce(col(c), lit(default_date)))
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def parse_datetime(df: DataFrame, columns, args):
    """
    Args:
      - target_type: 'date'|'timestamp' (default: 'date')
      - formats: list[str] of formats, e.g. ['yyyy-MM-dd','dd/MM/yyyy','MM-dd-yyyy']
      - into: str or None  -> if provided and len(columns)==1, write into this column name
      - keep_original: bool (default: True)
    """
    target_type = args.get('target_type', 'date')
    formats = args.get('formats', ['yyyy-MM-dd'])
    into = args.get('into', None)
    keep_original = args.get('keep_original', True)

    for c in columns:
        parsed = None
        for fmt in formats:
            candidate = to_timestamp(col(c), fmt) if target_type == 'timestamp' else to_date(col(c), fmt)
            parsed = candidate if parsed is None else coalesce(parsed, candidate)

        out_col = into if (into and len(columns) == 1) else c
        df = df.withColumn(out_col, parsed)
        if into and not keep_original and out_col != c:
            df = df.drop(c)
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Register built-in cleansing functions
register_cleansing_function("normalize_text", normalize_text)
register_cleansing_function("fill_nulls", fill_nulls)
register_cleansing_function("parse_datetime", parse_datetime)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
