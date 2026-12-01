"""One fetch run, in plain Python (no Dagster here).

For a feed from the fetch run projection:
  1. conex_api_client     → open a fetch run
  2. for each location: GET the provider → farmgrid_api_client (land the payload)
  3. conex_api_client     → close the fetch run (always, even if something broke)

The two clients are Dagster resources (resources.py), passed in by the asset.
The helpers (projection, run window, URL, provider call) are in fetch_run_helper.py.
"""

import json
import logging
from datetime import UTC, datetime

from feeder.fetch_run_helper import Feed, build_url, call_provider, load_locations, location_key, run_window

log = logging.getLogger(__name__)


def run_fetch(feed: Feed, run_id: str, trigger: str, conex_api_client, farmgrid_api_client, logger=log) -> dict:
    """Runs one fetch run for a feed, now. Returns what happened, per location."""
    locations = load_locations()
    start, end, date = run_window(feed, datetime.now(UTC))
    fetch_run_number = conex_api_client.open_fetch_run(feed, run_id, trigger, start, end, len(locations))
    logger.info(f"opened fetch run {fetch_run_number} for {feed.dataset_name} "
                f"({trigger}, {date}, {len(locations)} locations)")

    results, failures = [], []
    try:
        for location in locations:
            key = f"{location_key(location)}:{date}"
            try:
                url, safe_url = build_url(feed, location, date)
                payload = call_provider(url, feed.fetch_config.timeout_seconds)
                logger.info(f"raw payload for {key} from {safe_url}:\n{json.dumps(payload, indent=2)}")
                farmgrid_api_client.land_payload(fetch_run_number, key, payload, safe_url, date)
                results.append({"location": location_key(location), "status": "landed", "url": safe_url, "error": None})
            except Exception as error:    # one location failing never stops the others
                logger.warning(f"{key}: {error}")
                failures.append({"key": key, "error": str(error)})
                results.append({"location": location_key(location), "status": "failed", "url": None, "error": str(error)})
    finally:
        fetch_run = conex_api_client.close_fetch_run(fetch_run_number, failures)

    logger.info(f"closed fetch run {fetch_run_number}: {fetch_run['state']}")
    return {"fetch_run_number": fetch_run_number, "state": fetch_run["state"], "date": date, "locations": results}
