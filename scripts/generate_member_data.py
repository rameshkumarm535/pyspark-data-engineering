"""
Healthcare Member Data Generator

Purpose:
    Generate synthetic healthcare insurance member data
    for the end-to-end data engineering project.

Output:
    data/raw/members/members.csv

Includes:
    - Valid member records
    - Missing member ID
    - Invalid date of birth
    - Missing policy ID
    - Invalid coverage dates
    - Invalid state and ZIP code
    - Duplicate member record
"""

import csv
import random
import argparse
from pathlib import Path
from datetime import date, timedelta


# Resolve project root dynamically
PROJECT_ROOT = Path(__file__).resolve().parents[1]

OUTPUT_FILE = (
    PROJECT_ROOT / "data" / "raw" / "members" / "members.csv"
)


# Synthetic reference data
FIRST_NAMES = [
    "John", "David", "Robert", "Michael", "James",
    "Mary", "Jennifer", "Patricia", "Linda", "Elizabeth",
    "William", "Richard", "Barbara", "Susan", "Jessica"
]

LAST_NAMES = [
    "Smith", "Johnson", "Brown", "Taylor", "Anderson",
    "Thomas", "Jackson", "White", "Harris", "Martin",
    "Thompson", "Garcia", "Wilson", "Moore", "Clark"
]

GENDERS = ["M", "F", "X"]

STATES = [
    "TX", "CA", "NY", "FL", "IL",
    "WA", "GA", "NC", "OH", "MI"
]

MEMBER_STATUSES = ["ACTIVE", "INACTIVE"]


def random_date(start_date, end_date, rng):
    """Generate a random date within the given range."""

    days = (end_date - start_date).days

    return start_date + timedelta(
        days=rng.randint(0, days)
    )


def generate_valid_member(member_number, rng):
    """Generate one valid synthetic healthcare member."""

    today = date.today()

    date_of_birth = random_date(
        date(1940, 1, 1),
        date(2008, 12, 31),
        rng
    )

    coverage_start = random_date(
        date(2023, 1, 1),
        today,
        rng
    )

    member_status = rng.choice(MEMBER_STATUSES)

    if member_status == "ACTIVE":
        coverage_end = ""
    else:
        coverage_end = random_date(
            coverage_start,
            today,
            rng
        ).isoformat()

    return {
        "member_id": f"MEM{member_number:06d}",
        "first_name": rng.choice(FIRST_NAMES),
        "last_name": rng.choice(LAST_NAMES),
        "date_of_birth": date_of_birth.isoformat(),
        "gender": rng.choice(GENDERS),
        "policy_id": f"POL{member_number:06d}",
        "coverage_start_date": coverage_start.isoformat(),
        "coverage_end_date": coverage_end,
        "member_status": member_status,
        "state": rng.choice(STATES),
        "zip_code": f"{rng.randint(10000, 99999):05d}"
    }


def generate_invalid_records(valid_members):
    """Create deliberate data quality issues."""

    invalid_records = []

    # 1. Missing member ID
    record = valid_members[0].copy()
    record["member_id"] = ""
    invalid_records.append(record)

    # 2. Invalid date of birth
    record = valid_members[1].copy()
    record["date_of_birth"] = "1995-13-45"
    invalid_records.append(record)

    # 3. Missing policy ID
    record = valid_members[2].copy()
    record["policy_id"] = ""
    invalid_records.append(record)

    # 4. Coverage end date before coverage start date
    record = valid_members[3].copy()
    record["coverage_start_date"] = "2025-06-01"
    record["coverage_end_date"] = "2024-01-01"
    invalid_records.append(record)

    # 5. Invalid state and ZIP code
    record = valid_members[4].copy()
    record["state"] = "XX"
    record["zip_code"] = "12A45"
    invalid_records.append(record)

    # 6. Duplicate member record
    record = valid_members[5].copy()
    invalid_records.append(record)

    return invalid_records


def generate_member_data(total_records=1000, seed=42):
    """Generate member data and write it to CSV."""

    if total_records < 7:
        raise ValueError(
            "total_records must be at least 7"
        )

    rng = random.Random(seed)

    # Six records are reserved for deliberate anomalies
    valid_count = total_records - 6

    valid_members = [
        generate_valid_member(i, rng)
        for i in range(1, valid_count + 1)
    ]

    invalid_members = generate_invalid_records(valid_members)

    all_members = valid_members + invalid_members

    # Shuffle to simulate a real source feed
    rng.shuffle(all_members)

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    fieldnames = [
        "member_id",
        "first_name",
        "last_name",
        "date_of_birth",
        "gender",
        "policy_id",
        "coverage_start_date",
        "coverage_end_date",
        "member_status",
        "state",
        "zip_code"
    ]

    with open(
        OUTPUT_FILE,
        mode="w",
        newline="",
        encoding="utf-8"
    ) as csv_file:

        writer = csv.DictWriter(
            csv_file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(all_members)

    print("Healthcare member data generated successfully!")
    print(f"Output file: {OUTPUT_FILE}")
    print(f"Total records: {len(all_members)}")
    print(f"Valid records: {len(valid_members)}")
    print(f"Records with deliberate issues: {len(invalid_members)}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Generate synthetic healthcare member data"
    )

    parser.add_argument(
        "--records",
        type=int,
        default=1000,
        help="Total number of records to generate"
    )

    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for reproducible data"
    )

    args = parser.parse_args()

    generate_member_data(
        total_records=args.records,
        seed=args.seed
    )
