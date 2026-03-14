import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
import helpers.utils as utils


def to_int_key(series):
    """Convert a key series to nullable integer (Int64), NaN stays as pd.NA."""
    return pd.to_numeric(series, errors="coerce").astype("Int64")


def load_dim_time(df: pd.DataFrame, conn_id: str) -> pd.DataFrame:

    if "time" not in df.columns:
        print("time column not found - skipping dim_time")
        df["time_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" with None
    df["time"] = df["time"].replace("-", None)

    # Convert to proper time object
    df["time"] = pd.to_datetime(df["time"], format="%H:%M:%S", errors="coerce")

    df = df[df["time"].notna()]

    if df.empty:
        df["time_key"] = pd.NA
        return df

    time_df = pd.DataFrame({
        "time_key": df["time"].dt.strftime("%H%M%S").astype(int),
        "full_time": df["time"].dt.time,
        "hour": df["time"].dt.hour,
        "minute": df["time"].dt.minute,
        "second": df["time"].dt.second,
    }).drop_duplicates()

    for _, row in time_df.iterrows():
        cursor.execute("""
            INSERT INTO dim_time (
                time_key, full_time, hour, minute, second
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (time_key) DO NOTHING;
        """, (
            row["time_key"],
            row["full_time"],
            row["hour"],
            row["minute"],
            row["second"]
        ))

    conn.commit()

    df["time_key"] = to_int_key(df["time"].dt.strftime("%H%M%S"))

    cursor.close()
    conn.close()

    return df

def load_dim_date(df: pd.DataFrame, conn_id: str) -> pd.DataFrame:

    if "date" not in df.columns:
        print("date column not found - skipping dim_date")
        df["date_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" with None
    df["date"] = df["date"].replace("-", None)

    # Convert to datetime safely
    df["date"] = pd.to_datetime(df["date"], errors="coerce")

    df = df[df["date"].notna()]

    if df.empty:
        df["date_key"] = pd.NA
        return df

    date_df = pd.DataFrame({
        "date_key": df["date"].dt.strftime("%Y%m%d").astype(int),
        "full_date": df["date"].dt.date,
        "day": df["date"].dt.day,
        "month": df["date"].dt.month,
        "month_name": df["date"].dt.month_name(),
        "year": df["date"].dt.year,
        "day_of_week": df["date"].dt.day_name()
    }).drop_duplicates()

    for _, row in date_df.iterrows():
        cursor.execute("""
            INSERT INTO dim_date (
                date_key, full_date, day, month, month_name, year, day_of_week
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (date_key) DO NOTHING;
        """, (
            row["date_key"],
            row["full_date"],
            row["day"],
            row["month"],
            row["month_name"],
            row["year"],
            row["day_of_week"]
        ))

    conn.commit()

    df["date_key"] = to_int_key(df["date"].dt.strftime("%Y%m%d"))

    cursor.close()
    conn.close()

    return df

def load_dim_resource(df: pd.DataFrame, conn_id: str) -> pd.DataFrame:

    if "cs-uri-stem" not in df.columns:
        print("uri_stem not found - skipping dim_resource")
        df["resource_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" and None
    df["cs-uri-stem"] = df["cs-uri-stem"].replace("-", None).fillna("/")
    df["cs-uri-query"] = df["cs-uri-query"].replace("-", None).fillna("")

    # Derive file extension
    def extract_extension(uri):
        uri = uri.split("?")[0]
        if "." in uri:
            return uri.split(".")[-1].lower()
        return None

    df["file_extension"] = df["cs-uri-stem"].apply(extract_extension)
    df["is_directory"] = df["file_extension"].isna()

    resource_df = df[[
        "cs-uri-stem",
        "cs-uri-query",
        "file_extension",
        "is_directory"
    ]].drop_duplicates()

    for _, row in resource_df.iterrows():
        cursor.execute("""
            INSERT INTO dim_resource (
                uri_stem,
                uri_query,
                file_extension,
                is_directory
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING;
        """, (
            row["cs-uri-stem"],
            row["cs-uri-query"],
            row["file_extension"],
            row["is_directory"]
        ))

    conn.commit()

    cursor.execute("""
        SELECT resource_key, uri_stem, uri_query
        FROM dim_resource;
    """)

    mapping = {}
    for key, stem, query in cursor.fetchall():
        mapping[(stem, query)] = key

    df["resource_key"] = to_int_key(df.apply(
        lambda row: mapping.get((row["cs-uri-stem"], row["cs-uri-query"])),
        axis=1
    ))

    cursor.close()
    conn.close()

    return df

def load_dim_browser(df, conn_id) -> pd.DataFrame:

    if "cs(User-Agent)" not in df.columns:
        print("user_agent not found - skipping dim_browser")
        df["browser_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" with None
    df["cs(User-Agent)"] = df["cs(User-Agent)"].replace("-", None)

    df[["browser_name", "browser_version"]] = df["cs(User-Agent)"].apply(
        lambda ua: utils.parse_browser(ua)
    ).apply(lambda x: pd.Series(x))

    cursor.execute("""
        SELECT browser_name, browser_version
        FROM dim_browser;
    """)

    existing = {(row[0], row[1]) for row in cursor.fetchall()}

    unique_browsers = set(
        df[["browser_name", "browser_version"]]
        .drop_duplicates()
        .itertuples(index=False, name=None)
    )

    new_browsers = unique_browsers - existing

    print(f"New browsers to insert: {len(new_browsers)}")

    for name, version in new_browsers:
        cursor.execute("""
            INSERT INTO dim_browser (
                browser_name,
                browser_version
            )
            VALUES (%s, %s)
            ON CONFLICT (browser_name, browser_version)
            DO NOTHING;
        """, (name, version))

    conn.commit()

    cursor.execute("""
        SELECT browser_key, browser_name, browser_version
        FROM dim_browser;
    """)

    mapping = {
        (name, version): key
        for key, name, version in cursor.fetchall()
    }

    df["browser_key"] = to_int_key(df.apply(
        lambda row: mapping.get(
            (row["browser_name"], row["browser_version"])
        ),
        axis=1
    ))

    cursor.close()
    conn.close()

    return df

def load_dim_client(df, conn_id) -> pd.DataFrame:

    if "c-ip" not in df.columns:
        print("client_ip not found - skipping dim_client")
        df["client_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" with UNKNOWN
    df["c-ip"] = df["c-ip"].replace("-", None).fillna("UNKNOWN")

    crawler_ips_in_batch = set(
        df[df["cs-uri-stem"].str.lower() == "/robots.txt"]["c-ip"]
    )

    cursor.execute("""
        SELECT client_ip, is_crawler
        FROM dim_client;
    """)
    existing_clients = {row[0]: row[1] for row in cursor.fetchall()}

    unique_ips = set(df["c-ip"].drop_duplicates())

    print(f"Existing IPs: {len(existing_clients)}")

    for ip in unique_ips:

        is_crawler_now = ip in crawler_ips_in_batch

        if ip not in existing_clients:
            country, city, region, _ = utils.geo_lookup_ip2location(ip)

            crawler_name = None
            if is_crawler_now:
                crawler_name = df[df["c-ip"] == ip]["browser_name"].iloc[0]

            cursor.execute("""
                INSERT INTO dim_client (
                    client_ip,
                    country,
                    city,
                    region,
                    is_crawler,
                    crawler_name
                )
                VALUES (%s, %s, %s, %s, %s, %s);
            """, (
                ip,
                country,
                city,
                region,
                is_crawler_now,
                crawler_name
            ))

        else:
            was_crawler = existing_clients[ip]

            if not was_crawler and is_crawler_now:
                crawler_name = df[df["c-ip"] == ip]["browser_name"].iloc[0]

                cursor.execute("""
                    UPDATE dim_client
                    SET is_crawler = TRUE,
                        crawler_name = %s
                    WHERE client_ip = %s;
                """, (
                    crawler_name,
                    ip
                ))

    conn.commit()

    cursor.execute("""
        SELECT client_key, client_ip
        FROM dim_client;
    """)

    mapping = {ip: key for key, ip in cursor.fetchall()}

    df["client_key"] = to_int_key(df["c-ip"].map(mapping))

    cursor.close()
    conn.close()

    return df

def load_dim_status(df: pd.DataFrame, conn_id: str) -> pd.DataFrame:

    required_cols = ["sc-status", "sc-substatus", "sc-win32-status"]
    for col in required_cols:
        if col not in df.columns:
            print(f"{col} not found - skipping dim_status")
            df["status_key"] = pd.NA
            return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" with None then convert
    for col in required_cols:
        df[col] = df[col].replace("-", None)

    df["sc-status"] = pd.to_numeric(df["sc-status"], errors="coerce")
    df["sc-substatus"] = pd.to_numeric(df["sc-substatus"], errors="coerce")
    df["sc-win32-status"] = pd.to_numeric(df["sc-win32-status"], errors="coerce")

    df = df[df["sc-status"].notna()]

    if df.empty:
        df["status_key"] = pd.NA
        return df

    df["is_error"] = df["sc-status"] >= 400

    status_df = df[[
        "sc-status",
        "sc-substatus",
        "sc-win32-status",
        "is_error"
    ]].drop_duplicates()

    for _, row in status_df.iterrows():
        cursor.execute("""
            INSERT INTO dim_status (
                http_status,
                sub_status,
                win32_status,
                is_error
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (http_status, sub_status, win32_status)
            DO NOTHING;
        """, (
            int(row["sc-status"]),
            int(row["sc-substatus"]) if pd.notna(row["sc-substatus"]) else None,
            int(row["sc-win32-status"]) if pd.notna(row["sc-win32-status"]) else None,
            bool(row["is_error"])
        ))

    conn.commit()

    cursor.execute("""
        SELECT status_key, http_status, sub_status, win32_status
        FROM dim_status;
    """)

    mapping = {}
    for key, http, sub, win32 in cursor.fetchall():
        mapping[(http, sub, win32)] = key

    df["status_key"] = to_int_key(df.apply(
        lambda row: mapping.get((
            int(row["sc-status"]),
            int(row["sc-substatus"]) if pd.notna(row["sc-substatus"]) else None,
            int(row["sc-win32-status"]) if pd.notna(row["sc-win32-status"]) else None
        )),
        axis=1
    ))

    cursor.close()
    conn.close()

    return df

def load_dim_os(df, conn_id):

    if "cs(User-Agent)" not in df.columns:
        print("user_agent missing - skipping dim_os")
        df["os_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" with None
    df["cs(User-Agent)"] = df["cs(User-Agent)"].replace("-", None)

    df[["os_name", "os_version"]] = df["cs(User-Agent)"].apply(
        lambda ua: utils.parse_os(ua)
    ).apply(lambda x: pd.Series(x))

    os_df = df[["os_name", "os_version"]].drop_duplicates()

    cursor.execute("""
        SELECT os_name, os_version
        FROM dim_os;
    """)
    existing = {(row[0], row[1]) for row in cursor.fetchall()}

    unique_values = set(os_df.itertuples(index=False, name=None))
    new_values = unique_values - existing

    for os_name, os_version in new_values:
        cursor.execute("""
            INSERT INTO dim_os (
                os_name,
                os_version
            )
            VALUES (%s, %s)
            ON CONFLICT (os_name, os_version)
            DO NOTHING;
        """, (os_name, os_version))

    conn.commit()

    cursor.execute("""
        SELECT os_key, os_name, os_version
        FROM dim_os;
    """)

    mapping = {
        (os_name, os_version): key
        for key, os_name, os_version in cursor.fetchall()
    }

    df["os_key"] = to_int_key(df.apply(
        lambda row: mapping.get(
            (row["os_name"], row["os_version"])
        ),
        axis=1
    ))

    cursor.close()
    conn.close()

    return df

def load_dim_referrer(df, conn_id):

    if "cs(Referer)" not in df.columns:
        print("referer missing - skipping dim_referrer")
        df["referrer_key"] = pd.NA
        return df

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_conn()
    cursor = conn.cursor()

    # Replace "-" and empty with None
    df["cs(Referer)"] = df["cs(Referer)"].replace({"-": None, "": None})

    df["referrer_domain"] = df["cs(Referer)"].apply(utils.extract_domain)

    ref_df = df[df["cs(Referer)"].notna()][["cs(Referer)", "referrer_domain"]].drop_duplicates()

    cursor.execute("""
        SELECT referrer_url
        FROM dim_referrer;
    """)
    existing = {row[0] for row in cursor.fetchall()}

    new_rows = ref_df[~ref_df["cs(Referer)"].isin(existing)]

    for _, row in new_rows.iterrows():
        cursor.execute("""
            INSERT INTO dim_referrer (
                referrer_url,
                referrer_domain
            )
            VALUES (%s, %s)
            ON CONFLICT (referrer_url)
            DO NOTHING;
        """, (
            row["cs(Referer)"],
            row["referrer_domain"]
        ))

    conn.commit()

    cursor.execute("""
        SELECT referrer_key, referrer_url
        FROM dim_referrer;
    """)

    mapping = {url: key for key, url in cursor.fetchall()}

    df["referrer_key"] = to_int_key(
        df["cs(Referer)"].map(mapping).where(df["cs(Referer)"].notna(), None)
    )

    cursor.close()
    conn.close()

    return df


# Testing
if __name__ == "__main__":
    from parser import parse_log_file
    df = parse_log_file("iis_data/u_ex091024.log")

    df = load_dim_time(df, "warehouse_pg")
    df = load_dim_date(df, "warehouse_pg")
    df = load_dim_resource(df, "warehouse_pg")
    df = load_dim_browser(df, "warehouse_pg")
    df = load_dim_client(df, "warehouse_pg")
    df = load_dim_status(df, "warehouse_pg")
    df = load_dim_os(df, "warehouse_pg")
    df = load_dim_referrer(df, "warehouse_pg")

    print(df[["time", "time_key"]].head())
    print(df[["date", "date_key"]].head())
    print(df[["cs-uri-stem", "resource_key"]].head())
    print(df[["browser_name", "browser_key"]].head())
    print(df[["c-ip", "client_key"]].head())
    print(df[["sc-status", "status_key"]].head())
    print(df[["os_name", "os_key"]].head())
    print(df[["cs(Referer)", "referrer_key"]].head())