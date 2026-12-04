"""
Check that a Global Nature Watch share link points to a saved area the
integration can watch, and say in plain words what to do when it doesn't.

Only the share link of an area saved under "My Areas" works. Country
dashboards, country map views and shapes drawn on the map have no saved area
behind them, so the integration can't read one from them.
"""
import logging
from typing import Optional
from urllib.parse import urlsplit

import httpx
import pydantic

from app.actions.gfwclient import AOIData, DataAPIAuthException, GFWClientException

logger = logging.getLogger(__name__)

SAVE_AREA_HINT = (
    "Save the area under My Areas in Global Nature Watch, then copy that area's share link "
    "into the route's share link field."
)


class ShareLinkCheck(pydantic.BaseModel):
    valid: bool
    message: str
    aoi_id: Optional[str] = None
    aoi_name: Optional[str] = None
    geostore_id: Optional[str] = None
    aoi_data: Optional[AOIData] = None


def describe_link(url: str) -> str:
    """What a link that isn't a saved-area link most likely opens, for the message."""
    try:
        parts = urlsplit(str(url))
        host = (parts.hostname or "").lower()
    except ValueError:
        return "an address that isn't a valid link"
    path = parts.path.lower()
    if not any(host == name or host.endswith("." + name) for name in ("globalforestwatch.org", "globalnaturewatch.org")):
        return "a page outside Global Nature Watch"
    if "/dashboards/country" in path:
        return "a country dashboard"
    if "/map/country" in path:
        return "a country map view"
    if "geostore" in str(url).lower():
        return "a shape drawn on the map"
    if "/map" in path:
        return "a map view"
    if "/dashboards" in path:
        return "a dashboard"
    return "a page that isn't a saved area"


def _invalid(message: str, **extra) -> ShareLinkCheck:
    return ShareLinkCheck(valid=False, message=message, **extra)


async def check_share_link(dataapi, url) -> ShareLinkCheck:
    """
    Read the saved area behind `url` with the integration's sign-in.

    Never raises for a link problem: the answer carries a message to show the
    user. Sign-in and connection failures still raise, since they aren't about
    the link.
    """
    url = str(url)
    try:
        aoi_id = await dataapi.aoi_from_url(url)
    except GFWClientException as e:
        # A short link is described by where it led, not by the short link itself.
        opened = getattr(e, "resolved_url", None) or url
        return _invalid(
            f"The share link doesn't point to a saved area: it opens {describe_link(opened)}. {SAVE_AREA_HINT}"
        )
    except httpx.HTTPError:
        # Not a Global Nature Watch area link, and following it failed too.
        return _invalid(f"The share link couldn't be opened, so no saved area could be read from it. {SAVE_AREA_HINT}")

    try:
        aoi_data = await dataapi.get_aoi(aoi_id=aoi_id)
    except DataAPIAuthException:
        # The integration's sign-in was refused: not a problem with the link.
        raise
    except Exception as e:
        status = getattr(getattr(e, "response", None), "status_code", None)
        if status in (401, 403, 404) or isinstance(e, GFWClientException):
            return _invalid(
                f"The share link points to area {aoi_id}, but Global Nature Watch didn't return it "
                f"(it may have been deleted or not be shared). {SAVE_AREA_HINT}",
                aoi_id=aoi_id,
            )
        raise

    if not aoi_data.attributes.geostore:
        return _invalid(
            f"The saved area '{aoi_data.attributes.name}' has no shape attached, so there's nothing to watch. "
            "Draw or upload the area's shape in Global Nature Watch and save it again.",
            aoi_id=aoi_data.id, aoi_name=aoi_data.attributes.name,
        )

    return ShareLinkCheck(
        valid=True,
        message=f"The share link points to the saved area '{aoi_data.attributes.name}'.",
        aoi_id=aoi_data.id,
        aoi_name=aoi_data.attributes.name,
        geostore_id=aoi_data.attributes.geostore,
        aoi_data=aoi_data,
    )
