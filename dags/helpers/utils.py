import requests
import re
from user_agents import parse
from urllib.parse import urlparse
from airflow.models import Variable

IP2LOCATION_API_KEY = Variable.get("IP2LOCATION_API_KEY")

def geo_lookup_ip2location(ip):
    try:
        url = (
            f"https://api.ip2location.io/"
            f"?key={IP2LOCATION_API_KEY}"
            f"&ip={ip}"
            f"&format=json"
        )

        response = requests.get(url, timeout=5)

        if response.status_code == 200:
            data = response.json()

            return (
                data.get("country_name"),
                data.get("city_name"),
                data.get("region_name"),
                data.get("zip_code"),
            )

        return None, None, None, None

    except Exception:
        return None, None, None, None

def parse_browser(user_agent):

    if not user_agent or user_agent.strip() == "-":
        return "Unknown", None

    # Decode URL-encoded spaces (+ signs)
    from urllib.parse import unquote_plus
    user_agent = unquote_plus(user_agent)

    ua = user_agent.lower()

    # Manual fix for old IE (MSIE token) - IE 6, 7, 8, 9, 10
    if "msie" in ua:
        match = re.search(r"msie\s*(\d+\.\d+)", ua)
        if match:
            return "Internet Explorer", match.group(1)
        return "Internet Explorer", None

    # Manual fix for IE 11 (no MSIE token, uses Trident)
    if "trident" in ua:
        match = re.search(r"rv:(\d+\.\d+)", ua)
        if match:
            return "Internet Explorer", match.group(1)
        return "Internet Explorer", None

    try:
        parsed = parse(user_agent)

        browser = parsed.browser.family or "Unknown"
        version = parsed.browser.version_string or None

        return browser, version

    except Exception:
        return "Unknown", None

def parse_os(user_agent):

    if not user_agent or user_agent.strip() == "-":
        return "Unknown", None

    # Decode URL-encoded spaces (+ signs)
    from urllib.parse import unquote_plus
    user_agent = unquote_plus(user_agent)

    ua = user_agent.lower()

    # Map Windows NT versions to friendly names
    windows_nt_map = {
        "5.0": "Windows 2000",
        "5.1": "Windows XP",
        "5.2": "Windows XP x64",
        "6.0": "Windows Vista",
        "6.1": "Windows 7",
        "6.2": "Windows 8",
        "6.3": "Windows 8.1",
        "10.0": "Windows 10/11",
    }

    match = re.search(r"windows\s*nt\s*(\d+\.\d+)", ua)
    if match:
        nt_version = match.group(1)
        friendly_name = windows_nt_map.get(nt_version, f"Windows NT {nt_version}")
        return friendly_name, nt_version

    try:
        parsed = parse(user_agent)

        os_name = parsed.os.family or "Unknown"
        os_version = parsed.os.version_string or None

        return os_name, os_version

    except Exception:
        return "Unknown", None

def extract_domain(referrer_url):

    if not referrer_url or referrer_url == "-":
        return None

    try:
        parsed = urlparse(referrer_url)

        # If scheme missing, prepend http
        if not parsed.netloc:
            parsed = urlparse("http://" + referrer_url)

        return parsed.netloc.lower()

    except Exception:
        return None

