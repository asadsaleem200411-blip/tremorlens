
"""
Earthquake Data Validator
TremorLens Project

Checks earthquake records for:
- Missing values
- Invalid latitude
- Invalid longitude
- Invalid magnitude
- Invalid depth
"""

from typing import Any


def validate_earthquake(record: dict[str, Any]) -> list[str]:
    """
    Validate one earthquake record.

    Returns a list of validation errors.
    An empty list means the record passed these checks.
    """

    errors = []

    # Check required fields
    required_fields = ["latitude", "longitude", "magnitude"]

    for field in required_fields:
        if field not in record or record[field] is None:
            errors.append(f"Missing value: {field}")

    # Check latitude
    latitude = record.get("latitude")

    if latitude is not None:
        try:
            latitude = float(latitude)

            if not -90 <= latitude <= 90:
                errors.append("Latitude must be between -90 and 90")

        except (ValueError, TypeError):
            errors.append("Latitude must be a valid number")

    # Check longitude
    longitude = record.get("longitude")

    if longitude is not None:
        try:
            longitude = float(longitude)

            if not -180 <= longitude <= 180:
                errors.append("Longitude must be between -180 and 180")

        except (ValueError, TypeError):
            errors.append("Longitude must be a valid number")

    # Check magnitude
    magnitude = record.get("magnitude")

    if magnitude is not None:
        try:
            magnitude = float(magnitude)

            if not -2 <= magnitude <= 10:
                errors.append("Magnitude is outside the accepted range")

        except (ValueError, TypeError):
            errors.append("Magnitude must be a valid number")

    # Check depth if provided
    depth = record.get("depth")

    if depth is not None:
        try:
            depth = float(depth)

            if depth < 0:
                errors.append("Depth cannot be negative")

        except (ValueError, TypeError):
            errors.append("Depth must be a valid number")

    return errors


def validate_dataset(records: list[dict[str, Any]]) -> dict[str, Any]:
    """
    Validate a list of earthquake records.
    """

    valid_records = 0
    invalid_records = 0
    report = []

    for index, record in enumerate(records, start=1):

        errors = validate_earthquake(record)

        if errors:
            invalid_records += 1

            report.append({
                "record": index,
                "status": "Invalid",
                "errors": errors
            })

        else:
            valid_records += 1

            report.append({
                "record": index,
                "status": "Valid",
                "errors": []
            })

    return {
        "total_records": len(records),
        "valid_records": valid_records,
        "invalid_records": invalid_records,
        "details": report
    }


if __name__ == "__main__":

    sample_data = [
        {
            "latitude": 33.7,
            "longitude": 73.0,
            "magnitude": 5.2,
            "depth": 30
        },
        {
            "latitude": 120,
            "longitude": 75,
            "magnitude": 4.5,
            "depth": 20
        },
        {
            "latitude": 34.0,
            "longitude": None,
            "magnitude": 3.8,
            "depth": -5
        }
    ]

    result = validate_dataset(sample_data)

    print("\nEARTHQUAKE DATA VALIDATION REPORT")
    print("--------------------------------")

    print("Total Records:", result["total_records"])
    print("Valid Records:", result["valid_records"])
    print("Invalid Records:", result["invalid_records"])

    for item in result["details"]:
        print(f"\nRecord {item['record']}: {item['status']}")

        for error in item["errors"]:
            print(" -", error)
