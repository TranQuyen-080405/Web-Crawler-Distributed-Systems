import requests


def fetch(url: str, user_agent: str, timeout: float) -> tuple[int, str]:
    # shortcut: 2xx bodies are stored as text, upgrade when non-HTML responses must be skipped
    response = requests.get(url, timeout=timeout, headers={"User-Agent": user_agent})
    if response.encoding == "ISO-8859-1":
        response.encoding = response.apparent_encoding
    return response.status_code, response.text if response.ok else ""
