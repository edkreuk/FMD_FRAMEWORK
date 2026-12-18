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

def handle_cleansing_functions(df: DataFrame, cleansing_rules, audit_fn=None, **audit_context):
    """Apply rules in order; optional auditing records invocation, not lazy Spark execution."""
    import hashlib
    import json
    from time import perf_counter

    def audit(rule, ordinal, status, started, error=None, snapshot=None):
        if audit_fn is None:
            return
        duration_ms = int((perf_counter() - started) * 1000)
        try:
            if snapshot is None:
                snapshot = json.dumps(rule, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
            configured = json.loads(snapshot)
            parameters = configured.get("parameters") if isinstance(configured, dict) else None
            function = configured.get("function") if isinstance(configured, dict) else None
            columns = configured.get("columns") if isinstance(configured, dict) else None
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

    for ordinal, rule in enumerate(rules, start=1):
        started = perf_counter()
        snapshot = None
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
            started = perf_counter()
            result = dynamic_call_cleansing_function(df, function, columns, parameters)
            if not isinstance(result, DataFrame):
                raise TypeError(f"Function '{function}' must return a DataFrame.")
        except Exception as error:
            audit(rule, ordinal, "Error", started, error, snapshot)
            raise
        audit(rule, ordinal, "Applied", started, snapshot=snapshot)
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
