import pandas as pd

# Read provider source data
df = pd.read_csv(
    "data/raw/providers/providers.csv",
    dtype=str
)

print("========== PROVIDER DATA QUALITY REPORT ==========")

print("\nTotal provider records:", len(df))

# 1. Duplicate provider IDs
duplicates = df[
    df.duplicated(
        subset=["provider_id"],
        keep=False
    )
]

print("\nDuplicate Provider Records:")
print(duplicates.to_string(index=False))

# 2. Missing provider names
null_names = df[df["provider_name"].isna()]

print("\nMissing Provider Names:")
print(null_names.to_string(index=False))

# 3. Invalid NPI (must contain 10 digits)
invalid_npi = df[
    ~df["npi"].fillna("").str.fullmatch(r"\d{10}")
]

print("\nInvalid NPI Records:")
print(invalid_npi.to_string(index=False))

# 4. Invalid US state codes
valid_states = {
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT",
    "DE", "FL", "GA", "HI", "ID", "IL", "IN",
    "IA", "KS", "KY", "LA", "ME", "MD", "MA",
    "MI", "MN", "MS", "MO", "MT", "NE", "NV",
    "NH", "NJ", "NM", "NY", "NC", "ND", "OH",
    "OK", "OR", "PA", "RI", "SC", "SD", "TN",
    "TX", "UT", "VT", "VA", "WA", "WV", "WI",
    "WY"
}

invalid_states = df[
    ~df["state"].fillna("").isin(valid_states)
]

print("\nInvalid State Records:")
print(invalid_states.to_string(index=False))

print("\n========== QUALITY CHECK COMPLETED ==========")