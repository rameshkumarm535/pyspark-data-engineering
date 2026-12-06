import pandas as pd
from pathlib import Path

print("Starting Provider Data Cleansing...")

# Define file paths
input_file = Path("data/raw/providers/providers.csv")
clean_file = Path("data/processed/providers/providers_cleaned.csv")
reject_file = Path("data/rejected/providers/providers_rejected.csv")

# Create output folders
clean_file.parent.mkdir(parents=True, exist_ok=True)
reject_file.parent.mkdir(parents=True, exist_ok=True)

# Read raw provider data
df = pd.read_csv(input_file, dtype=str)

print("Total raw records:", len(df))

# Initialize rejection reason
df["reject_reason"] = ""

# 1. Identify conflicting NPIs
npi_counts = df.groupby("provider_id")["npi"].nunique()
conflicting_ids = npi_counts[npi_counts > 1].index

df.loc[
    df["provider_id"].isin(conflicting_ids),
    "reject_reason"
] = "Conflicting NPI"

# 2. Validate NPI format
invalid_npi = ~df["npi"].fillna("").str.fullmatch(r"\d{10}")

df.loc[
    invalid_npi & df["reject_reason"].eq(""),
    "reject_reason"
] = "Invalid NPI"

# 3. Validate state
valid_states = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT",
    "DE", "FL", "GA", "HI", "ID", "IL", "IN",
    "IA", "KS", "KY", "LA", "ME", "MD", "MA",
    "MI", "MN", "MS", "MO", "MT", "NE", "NV",
    "NH", "NJ", "NM", "NY", "NC", "ND", "OH",
    "OK", "OR", "PA", "RI", "SC", "SD", "TN",
    "TX", "UT", "VT", "VA", "WA", "WV", "WI"
}

invalid_state = ~df["state"].fillna("").isin(valid_states)

df.loc[
    invalid_state & df["reject_reason"].eq(""),
    "reject_reason"
] = "Invalid State"

# 4. Recover missing names when one valid name exists
valid_names = (
    df.groupby("provider_id")["provider_name"]
    .apply(lambda s: s.dropna().unique().tolist())
)

for provider_id, names in valid_names.items():
    if len(names) == 1:
        mask = (
            df["provider_id"].eq(provider_id)
            & df["provider_name"].isna()
        )
        df.loc[mask, "provider_name"] = names[0]

# 5. Reject missing provider names
missing_name = df["provider_name"].isna()

df.loc[
    missing_name & df["reject_reason"].eq(""),
    "reject_reason"
] = "Missing Provider Name"

# 6. Separate valid and rejected records
rejected = df[df["reject_reason"] != ""].copy()
cleaned = df[df["reject_reason"] == ""].copy()

# 7. Remove exact duplicate records
original_clean_count = len(cleaned)

cleaned = cleaned.drop_duplicates(
    subset=[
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
)

removed_duplicates = original_clean_count - len(cleaned)

# Remove temporary column
cleaned = cleaned.drop(columns=["reject_reason"])

# 8. Save output files
cleaned.to_csv(clean_file, index=False)
rejected.to_csv(reject_file, index=False)

# 9. Display report
print("\n========== CLEANSING REPORT ==========")
print("Raw records:", len(df))
print("Clean records:", len(cleaned))
print("Rejected records:", len(rejected))
print("Exact duplicates removed:", removed_duplicates)

print("\nRejection reasons:")
print(rejected["reject_reason"].value_counts())

print("\nGenerated files:")
print(clean_file.resolve())
print(reject_file.resolve())

print("\nProvider cleansing completed successfully!")