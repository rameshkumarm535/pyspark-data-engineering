import csv
import random
import argparse
from pathlib import Path
from datetime import date, timedelta

PROJECT_ROOT = Path(__file__).resolve().parents[1]

OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "providers"
    / "providers.csv"
)

PROVIDER_TYPES = [
    "Hospital",
    "Clinic",
    "Diagnostic Center",
    "Specialist"
]

SPECIALTIES = [
    "Cardiology",
    "Orthopedics",
    "Neurology",
    "General Medicine",
    "Pediatrics",
    "Dermatology",
    "Radiology"
]

STATES = [
    "CA", "NY", "TX", "FL", "IL",
    "WA", "AZ", "GA", "NJ", "NC"
]


def generate_provider(provider_number):
    effective_date = date.today() - timedelta(
        days=random.randint(100, 1500)
    )

    is_active = random.choice([True, True, True, False])

    termination_date = ""

    if not is_active:
        termination_date = (
            effective_date
            + timedelta(days=random.randint(30, 500))
        ).isoformat()

    return {
        "provider_id": f"PRV{provider_number:06d}",
        "provider_name": (
            f"Healthcare Provider {provider_number}"
        ),
        "npi": f"{random.randint(1000000000, 1999999999)}",
        "provider_type": random.choice(PROVIDER_TYPES),
        "specialty": random.choice(SPECIALTIES),
        "state": random.choice(STATES),
        "network_status": (
            "IN_NETWORK" if is_active else "OUT_OF_NETWORK"
        ),
        "effective_date": effective_date.isoformat(),
        "termination_date": termination_date
    }


def generate_invalid_records(valid_records):
    invalid_records = []

    # Invalid provider ID
    record = valid_records[0].copy()
    record["provider_id"] = ""
    invalid_records.append(record)

    # Invalid NPI
    record = valid_records[1].copy()
    record["npi"] = "ABC123"
    invalid_records.append(record)

    # Missing provider name
    record = valid_records[2].copy()
    record["provider_name"] = ""
    invalid_records.append(record)

    # Invalid state
    record = valid_records[3].copy()
    record["state"] = "XX"
    invalid_records.append(record)

    # Duplicate provider record
    record = valid_records[4].copy()
    invalid_records.append(record)

    return invalid_records


def main(total_records):
    if total_records < 6:
        raise ValueError("Please generate at least 6 records.")

    random.seed(42)

    valid_count = total_records - 5

    valid_records = [
        generate_provider(i)
        for i in range(1, valid_count + 1)
    ]

    invalid_records = generate_invalid_records(valid_records)

    all_records = valid_records + invalid_records

    random.shuffle(all_records)

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    fieldnames = [
        "provider_id",
        "provider_name",
        "npi",
        "provider_type",
        "specialty",
        "state",
        "network_status",
        "effective_date",
        "termination_date"
    ]

    with open(
        OUTPUT_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )

        writer.writeheader()
        writer.writerows(all_records)

    print("\nProvider data generated successfully!")
    print(f"Output file: {OUTPUT_FILE}")
    print(f"Total records: {len(all_records)}")
    print(f"Valid records: {valid_count}")
    print("Records with deliberate issues: 5")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--records",
        type=int,
        default=500
    )

    args = parser.parse_args()

    main(args.records)
