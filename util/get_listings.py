import re
import sys

import requests
import logging
import json
import os
from dotenv import load_dotenv
from fastapi import HTTPException
from util.random_port import get_random_valid_port

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s", stream=sys.stdout)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()
PROXY_USERNAME = os.getenv("PROXY_USERNAME")
PROXY_PASSWORD = os.getenv("PROXY_PASSWORD")
BRIGHTDATA_API_KEY = os.getenv("BRIGHTDATA_API_KEY")
BRIGHTDATA_ZONE = os.getenv("BRIGHTDATA_ZONE", "firstmover_1")

SE_API_URL = "https://api-v6.streeteasy.com/"
BRIGHTDATA_API_URL = "https://ub.api.brightdata.com/request"

if not all([PROXY_USERNAME, PROXY_PASSWORD]):
    raise ValueError("Missing required proxy credentials in the environment variables.")


def _forbidden_response_metadata(response):
    """Summarize a 403 without retaining URLs, bodies, or credentials."""
    if response is None or response.status_code != 403:
        return None
    headers = response.headers
    server = headers.get("Server", "").lower()
    if "cloudflare" in server:
        server_family = "cloudflare"
    elif "akamai" in server:
        server_family = "akamai"
    elif "envoy" in server:
        server_family = "envoy"
    elif "nginx" in server:
        server_family = "nginx"
    else:
        server_family = "other" if server else "absent"

    edge_id = headers.get("CF-Ray", "")
    if not re.fullmatch(r"[0-9a-fA-F]{16}-[A-Z0-9]{3}", edge_id):
        edge_id = None
    content_type = headers.get("Content-Type", "").split(";", 1)[0].lower().strip()
    if content_type not in {"application/json", "text/html", "text/plain"}:
        content_type = "other" if content_type else "absent"

    return {
        "server_family": server_family,
        "content_type": content_type,
        "edge_request_id": edge_id,
        "has_request_id": "X-Request-Id" in headers,
        "has_proxy_status": "Proxy-Status" in headers,
        "has_via": "Via" in headers,
    }


def _log_fetch_failure(source, error, attempt=None):
    # Request exception messages can contain credential-bearing URLs.
    response = getattr(error, "response", None)
    logger.warning(
        "Listing fetch request failed: source=%s attempt=%s error=%s upstream_status=%s",
        source,
        attempt,
        type(error).__name__,
        response.status_code if response is not None else None,
    )
    if source == "v6":
        metadata = _forbidden_response_metadata(response)
        if metadata is not None:
            logger.warning(
                "Primary listing HTTP 403 metadata: attempt=%s %s",
                attempt,
                json.dumps(metadata, separators=(",", ":"), sort_keys=True),
            )



def fetch_listings(method="v6", per_page=None):
    """
    Fetch listings from StreetEasy directly or through the Bright Data fallback.
    :param per_page: Number of listings to fetch
    :param method: "v6" for the primary proxy path or "brightdata" for fallback
    """
    if method == "v6":
        response_data = fetch_listings_v6(per_page)
    elif method == "brightdata":
        response_data = fetch_listings_brightdata(per_page)
    else:
        raise ValueError("Invalid method. Choose 'v6' or 'brightdata'.")

    return response_data


def _listing_payload(per_page):
    return {
        "query": """
                query GetAllRentalListingDetails($input: SearchRentalsInput!) {
                    searchRentals(input: $input) {
                        search {
                            criteria
                        }
                        totalCount
                        edges {
                            ... on OrganicRentalEdge {
                                node {
                                    id
                                    areaName
                                    availableAt
                                    bedroomCount
                                    buildingType
                                    fullBathroomCount
                                    furnished
                                    geoPoint {
                                        latitude
                                        longitude
                                    }
                                    halfBathroomCount
                                    hasTour3d
                                    hasVideos
                                    isNewDevelopment
                                    leadMedia {
                                        photo {
                                            key
                                        }
                                        floorPlan {
                                            key
                                        }
                                        video {
                                            imageUrl
                                            id
                                            provider
                                        }
                                        tour3dUrl
                                    }
                                    leaseTerm
                                    livingAreaSize
                                    mediaAssetCount
                                    monthsFree
                                    noFee
                                    netEffectivePrice
                                    offMarketAt
                                    photos {
                                        key
                                    }
                                    price
                                    priceChangedAt
                                    priceDelta
                                    sourceGroupLabel
                                    sourceType
                                    state
                                    status
                                    street
                                    upcomingOpenHouse {
                                        startTime
                                        endTime
                                        appointmentOnly
                                    }
                                    unit
                                    zipCode
                                    urlPath
                                }
                            }
                        }
                    }
                }
            """,
        "variables": {
            "input": {
                "filters": {
                    "rentalStatus": "ACTIVE",
                    "areas": [1]
                },
                "page": 1,
                "perPage": per_page,
                "sorting": {
                    "attribute": "LISTED_AT",
                    "direction": "DESCENDING"
                },
                "userSearchToken": "3142397c-a6e6-4bb8-a6d3-330e1db1bf85",
                "adStrategy": "NONE"
            }
        }
    }


def _streeteasy_headers():
    return {
        "pragma": "no-cache",
        "cache-control": "no-cache",
        "sec-ch-ua-platform": '"macOS"',
        "x-forwarded-proto": "https",
        "sec-ch-ua": '"Google Chrome";v="159", "Not/A)Brand";v="8", "Chromium";v="159"',
        "sec-ch-ua-mobile": "?0",
        "app-version": "1.0.0",
        "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/159.0.0.0 Safari/537.36",
        "accept": "application/json",
        "apollographql-client-version": "version 3206e1f65e7a78ef71d2150e93010160bf1ebc1c",
        "content-type": "application/json",
        "apollographql-client-name": "srp-frontend-service",
        "os": "web",
        "dnt": "1",
        "origin": "https://streeteasy.com",
        "sec-fetch-site": "same-site",
        "sec-fetch-mode": "cors",
        "sec-fetch-dest": "empty",
        "referer": "https://streeteasy.com/",
        "accept-language": "en-US,en;q=0.9",
        "priority": "u=1, i",
    }



def _search_rentals(response):
    response_data = response.json()
    if response_data.get("errors"):
        raise ValueError("StreetEasy returned GraphQL errors")
    return response_data["data"]["searchRentals"]


def fetch_listings_v6(per_page):
    """Fetch listings using StreetEasy API v6 through Smartproxy."""
    payload = _listing_payload(per_page)
    headers = _streeteasy_headers()

    # Proxy setup — retry once with a different port on failure
    for attempt in range(2):
        random_port = get_random_valid_port()
        proxy_full_url = f"http://{PROXY_USERNAME}:{PROXY_PASSWORD}@state.smartproxy.com:{random_port}"
        proxies = {"http": proxy_full_url, "https": proxy_full_url}
        logger.debug("Fetching %s listings (attempt %d)", per_page, attempt + 1)

        try:
            response = requests.post(SE_API_URL, headers=headers, json=payload, proxies=proxies)
            response.raise_for_status()
            return _search_rentals(response)
        except (requests.exceptions.RequestException, ValueError, KeyError) as e:
            _log_fetch_failure("v6", e, attempt + 1)

    raise HTTPException(status_code=500, detail="Primary listing source unavailable") from None


def fetch_listings_brightdata(per_page):
    """Fetch the same StreetEasy GraphQL response through Web Unlocker."""
    if not BRIGHTDATA_API_KEY:
        raise HTTPException(status_code=500, detail="Bright Data API key is not configured")

    unlocker_request = {
        "zone": BRIGHTDATA_ZONE,
        "url": SE_API_URL,
        "format": "raw",
        "method": "POST",
        "body": json.dumps(_listing_payload(per_page), separators=(",", ":")),
        "headers": _streeteasy_headers(),
    }
    headers = {
        "Authorization": f"Bearer {BRIGHTDATA_API_KEY}",
        "Content-Type": "application/json",
    }

    try:
        response = requests.post(
            BRIGHTDATA_API_URL,
            headers=headers,
            json=unlocker_request,
            timeout=90,
        )
        response.raise_for_status()
        return _search_rentals(response)
    except (requests.exceptions.RequestException, ValueError, KeyError) as e:
        _log_fetch_failure("brightdata", e)
        raise HTTPException(status_code=500, detail="Fallback listing source unavailable") from None

if __name__ == "__main__":
    print(fetch_listings(method="v6", per_page=10))
