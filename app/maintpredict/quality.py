"""Contrôles Great Expectations appliqués avant publication en Silver."""

from __future__ import annotations

import great_expectations as gx


def validate_with_great_expectations(dataframe) -> dict:
    validator = gx.from_pandas(dataframe)
    validator.expect_column_values_to_not_be_null("machine_id")
    validator.expect_column_values_to_not_be_null("event_time")
    validator.expect_column_values_to_be_between(
        "temperature_c", min_value=-20.0, max_value=180.0
    )
    validator.expect_column_values_to_be_between(
        "vibration_mm_s", min_value=0.0, max_value=60.0
    )
    result = validator.validate()
    return {
        "success": bool(result.success),
        "evaluated_expectations": int(result.statistics["evaluated_expectations"]),
        "successful_expectations": int(result.statistics["successful_expectations"]),
        "unsuccessful_expectations": int(result.statistics["unsuccessful_expectations"]),
        "validation_result": result.to_json_dict(),
    }