import pandas as pd


def parse_log_file(file_path: str) -> pd.DataFrame:
    """
    Dynamically parses IIS log file based on #Fields header.
    Handles missing fields gracefully.
    """

    records = []
    current_fields = []

    with open(file_path, "r") as f:
        for line in f:

            line = line.strip()

            # Capture field definition
            if line.startswith("#Fields:"):
                current_fields = line.replace("#Fields:", "").strip().split()
                continue

            # Skip other comment lines
            if line.startswith("#") or not line:
                continue

            values = line.split()

            # Map fields dynamically
            record = {}

            for i, field in enumerate(current_fields):
                if i < len(values):
                    record[field] = None if values[i] == "-" else values[i]
                else:
                    record[field] = None

            records.append(record)

    df = pd.DataFrame(records)

    # Ensure required columns exist (fill missing)
    required_columns = [
        "date", "time", "s-ip", "cs-method", "cs-uri-stem",
        "cs-uri-query", "cs-username", "c-ip", "cs(User-Agent)",
        "cs(Referer)", "sc-status", "sc-substatus",
        "sc-win32-status", "time-taken"
    ]

    for col in required_columns:
        if col not in df.columns:
            df[col] = None

    # Convert numeric fields safely
    numeric_cols = ["sc-status", "sc-substatus", "sc-win32-status", "time-taken"]

    for col in numeric_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    return df

# Testing
if __name__ == "__main__":
    test_file = "iis_data/u_ex091024.log"
    df = parse_log_file(test_file)
    print(df.head())

