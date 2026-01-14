import json
from typing import Optional, Dict, Any
import difflib

from settings import settings


_TRANSLATIONS: Optional[Dict[str, Dict[str, str]]] = None


def _get_translations() -> Dict[str, Dict[str, str]]:
    global _TRANSLATIONS
    if _TRANSLATIONS is None:
        with open(settings.TRANSLATIONS_FILE, "r", encoding="utf-8") as f:
            _TRANSLATIONS = json.load(f)
    return _TRANSLATIONS


# A mapping dictionary from BW field name to Post field name and default value
_BRANDWATCH_MAPPING = {
    "author": ("author", ""),
    "contentSourceName": ("source", None),
    "countryCode": ("country_code", "oth"),
    "date": ("publication_timestamp", None),
    "url": ("url", ""),
    "reachEstimate": ("reach", 1),  # TODO: figure out a better default value
    "domain": ("domain", ""),
    "title": ("title", ""),
}


def _concat(content: str, title: str) -> str:
    # Concatenate the content and title fields
    if title and content:
        # Use fuzzy matching to check similarity
        similarity = difflib.SequenceMatcher(None, content, title).ratio()
        if similarity > 0.9:
            return content
        else:
            return title + "\n\n" + content
    return content or title or ""


def is_valid_mention(mention: dict) -> bool:
    # We do not want to include mentions that are just a reply
    # because they lack too much context
    return (mention.get("threadEntryType") or "").lower() != "reply"


def brandwatch_mention_to_post_fields(
    mention: dict,
    marketplace: str,
) -> Dict[str, Any]:
    # map Brandwatch fields to Post fields
    post_data: Dict[str, Any] = {
        mapped[0]: mention.get(original, None) or mapped[1]
        for original, mapped in _BRANDWATCH_MAPPING.items()
    }

    post_data["content"] = _concat(
        mention.get("fullText", ""), mention.get("title", "")
    )

    post_data["domain"] = (
        mention.get("domain", "")
        if mention.get("monthlyVisitors", 0) >= settings.MONTHLY_VISITOR_THRESHOLD
        else "other"
    )

    post_data["marketplace"] = marketplace
    post_data["raw_properties"] = mention

    # Make any data translations required
    for translate_key in _get_translations().keys():
        if translate_key in post_data.keys():
            translation_table = _get_translations()[translate_key]
            if post_data[translate_key] in translation_table:
                post_data[translate_key] = translation_table[
                    post_data[translate_key]
                ]  # noqa: E501
            elif "_" in translation_table:
                post_data[translate_key] = translation_table["_"]

    return post_data
