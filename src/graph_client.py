import time
import requests
from msal import ConfidentialClientApplication


class GraphClient:
    """Microsoft Graph API client using client-credentials (app-only) auth."""

    _TOKEN_ENDPOINT_TEMPLATE = "https://login.microsoftonline.com/{tenant}/oauth2/v2.0/token"
    _DEFAULT_SCOPE = ["https://graph.microsoft.com/.default"]

    def __init__(self, tenant_id: str, client_id: str, client_secret: str,
                 base_url: str = "https://graph.microsoft.com/v1.0"):
        self.base_url = base_url.rstrip("/")
        self._app = ConfidentialClientApplication(
            client_id,
            authority=f"https://login.microsoftonline.com/{tenant_id}",
            client_credential=client_secret,
        )
        token_response = self._app.acquire_token_for_client(scopes=self._DEFAULT_SCOPE)
        if "access_token" not in token_response:
            raise RuntimeError(
                f"Graph auth failed: {token_response.get('error_description', token_response)}"
            )
        self._token = token_response["access_token"]
        self._headers = {
            "Authorization": f"Bearer {self._token}",
            "Content-Type": "application/json",
        }

    # -- low-level helpers ---------------------------------------------------

    def get(self, endpoint: str, params: dict | None = None) -> dict:
        """GET with automatic retry on 429 (rate-limit) using exponential backoff."""
        url = endpoint if endpoint.startswith("http") else f"{self.base_url}{endpoint}"
        backoff = 1
        for attempt in range(6):
            resp = requests.get(url, headers=self._headers, params=params, timeout=30)
            if resp.status_code == 429:
                retry_after = int(resp.headers.get("Retry-After", backoff))
                time.sleep(retry_after)
                backoff = min(backoff * 2, 60)
                continue
            resp.raise_for_status()
            return resp.json()
        raise RuntimeError(f"Graph API rate-limited after 6 retries: {url}")

    def paginate(self, endpoint: str, params: dict | None = None) -> list[dict]:
        """Follow @odata.nextLink automatically; return flat list of all items."""
        items: list[dict] = []
        data = self.get(endpoint, params=params)
        items.extend(data.get("value", []))
        while "@odata.nextLink" in data:
            data = self.get(data["@odata.nextLink"])
            items.extend(data.get("value", []))
        return items

    # -- domain methods ------------------------------------------------------

    def get_all_sites(self) -> list[dict]:
        """Return every SharePoint site visible to the app registration."""
        return self.paginate("/sites", params={"search": "*"})

    def get_drives(self, site_id: str) -> list[dict]:
        return self.paginate(f"/sites/{site_id}/drives")

    def get_items(self, drive_id: str) -> list[dict]:
        """Full recursive file tree via delta query (not just top-level children)."""
        return self.paginate(f"/drives/{drive_id}/root/delta")
