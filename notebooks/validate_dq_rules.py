# Databricks notebook source
# MAGIC %md
# MAGIC # DQ Rule Validation
# MAGIC Validate data quality rules against a table and return summary results.
# MAGIC
# MAGIC **Note:** The `databricks-labs-dqx` library is installed via job environment dependencies.

# COMMAND ----------

# Get parameters
dbutils.widgets.text("table_name", "", "Table Name")
dbutils.widgets.text("rules", "[]", "Rules JSON")

table_name = dbutils.widgets.get("table_name")
rules_json = dbutils.widgets.get("rules")

# COMMAND ----------

import json
from datetime import datetime
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine

# Parse rules from JSON
try:
    rules = json.loads(rules_json)
except json.JSONDecodeError as e:
    dbutils.notebook.exit(json.dumps({
        "success": False,
        "error": f"Invalid rules JSON: {str(e)}"
    }))

if not rules:
    dbutils.notebook.exit(json.dumps({
        "success": False,
        "error": "No rules provided"
    }))


def _normalize_rule(rule):
    """Sanitize generated rule arguments before applying them.

    The AI generator can emit ``is_in_list`` allowed values wrapped in literal
    quotes (e.g. ``"'positivo'"`` instead of ``"positivo"``), which never match
    real data. Strip a single matching pair of surrounding quotes.
    """
    check = rule.get("check", {})
    if check.get("function") == "is_in_list":
        allowed = check.get("arguments", {}).get("allowed")
        if isinstance(allowed, list):
            cleaned = []
            for v in allowed:
                if isinstance(v, str) and len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
                    cleaned.append(v[1:-1])
                else:
                    cleaned.append(v)
            check["arguments"]["allowed"] = cleaned
    return rule


rules = [_normalize_rule(r) for r in rules]

print(f"Validating {len(rules)} rules against table: {table_name}")

# COMMAND ----------

# Load the table data
try:
    df = spark.table(table_name)
    total_rows = df.count()
    print(f"Loaded {total_rows} rows from {table_name}")
except Exception as e:
    dbutils.notebook.exit(json.dumps({
        "success": False,
        "error": f"Failed to load table: {str(e)}"
    }))

# COMMAND ----------

# Initialize DQ Engine and apply checks
ws = WorkspaceClient()
dq_engine = DQEngine(ws)

# Apply checks and split into valid/invalid DataFrames
try:
    valid_df, invalid_df = dq_engine.apply_checks_by_metadata_and_split(df, rules)

    valid_count = valid_df.count()
    invalid_count = invalid_df.count()

    print(f"Valid rows: {valid_count}")
    print(f"Invalid rows: {invalid_count}")
except Exception as e:
    dbutils.notebook.exit(json.dumps({
        "success": False,
        "error": f"Failed to apply checks: {str(e)}"
    }))

# COMMAND ----------

# Analyze rule-by-rule results.
# Evaluate each rule INDIVIDUALLY so violation counts are attributed exactly to
# the rule that produced them. This avoids depending on the internal structure
# or naming of DQX's _errors/_warnings entries (which do not equal the function
# name), which previously forced a fallback that blamed every rule for the total
# invalid-row count.
from pyspark.sql.functions import col, size

rule_results = []

for rule in rules:
    check_info = rule.get("check", {})
    func_name = check_info.get("function", "unknown")
    args = check_info.get("arguments", {})
    criticality = rule.get("criticality", "error")
    rule_name = rule.get("name", func_name)

    # Get column name from various possible field names
    column = args.get("column") or args.get("col_name") or \
             (args.get("columns", [None])[0] if args.get("columns") else None) or \
             (args.get("col_names", [None])[0] if args.get("col_names") else None) or "-"

    is_warn = criticality.lower() != "error"
    violation_count = 0
    status = "pass"

    try:
        # Apply just this one rule; only its criticality column will be populated.
        single_checked = dq_engine.apply_checks_by_metadata(df, [rule])
        target_col = "_warnings" if is_warn else "_errors"
        if target_col in single_checked.columns:
            # size() works for both array<struct> and map<> representations.
            violation_count = single_checked.filter(size(col(target_col)) > 0).count()
        status = ("warn" if is_warn else "fail") if violation_count > 0 else "pass"
    except Exception as e:
        # Could not evaluate this rule - surface it rather than silently passing.
        print(f"Warning: could not evaluate rule '{rule_name}' ({func_name}): {e}")
        status = "fail"

    print(f"Rule '{rule_name}' ({func_name}) on '{column}': {violation_count} violations -> {status}")

    rule_results.append({
        "rule_name": func_name,
        "column": str(column),
        "criticality": criticality,
        "status": status,
        "violation_count": violation_count,
        "details": f"Checked {func_name} on column '{column}'"
    })

# COMMAND ----------

# Calculate summary statistics
passed = sum(1 for r in rule_results if r["status"] == "pass")
failed = sum(1 for r in rule_results if r["status"] == "fail")
warnings = sum(1 for r in rule_results if r["status"] == "warn")

# Build output
output = {
    "success": True,
    "table_name": table_name,
    "validated_at": datetime.now().isoformat(),
    "total_rules": len(rules),
    "passed": passed,
    "failed": failed,
    "warnings": warnings,
    "total_rows": total_rows,
    "valid_rows": valid_count,
    "invalid_rows": invalid_count,
    "pass_rate": round((valid_count / total_rows * 100), 2) if total_rows > 0 else 0,
    "rule_results": rule_results
}

print(f"\n=== Validation Summary ===")
print(f"Total Rules: {len(rules)}")
print(f"Passed: {passed}, Failed: {failed}, Warnings: {warnings}")
print(f"Valid Rows: {valid_count}/{total_rows} ({output['pass_rate']}%)")

# COMMAND ----------

# Return result
dbutils.notebook.exit(json.dumps(output, default=str))
