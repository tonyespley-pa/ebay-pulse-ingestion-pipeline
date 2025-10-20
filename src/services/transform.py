import json
from typing import Optional, Dict, Any

from models import Post
from settings import settings


_TRANSLATIONS: Optional[Dict[str, Dict[str, str]]] = None
def _get_translations() -> Dict[str, Dict[str, str]]:
    global _TRANSLATIONS
    if _TRANSLATIONS is None:
        with open(settings.TRANSLATIONS_FILE, "r", encoding="utf-8") as f:
            _TRANSLATIONS = json.load(f)
    return _TRANSLATIONS


_BRANDWATCH_MAPPING = {
    "contentSourceName": "source",
    "countryCode": "country_code",
    "fullText": "content",
    "url": "url",
    "author": "author",
    "reachEstimate": "reach",
    "date": "publication_timestamp",
}


def brandwatch_mention_to_post(mention: dict) -> Post:
    # map Brandwatch fields to Post fields
    post_data: Dict[str, Any] = {
        translated:mention.get(original, None)
        for translated, original in _BRANDWATCH_MAPPING.items()
    }
    # Make any data translations required
    for translate_key in _get_translations().keys():
        if translate_key in post_data.keys():
            translation_table = _get_translations()[translate_key]
            if post_data[translate_key] in translation_table:
                post_data[translate_key] = translation_table[post_data[translate_key]]
            elif "_" in translation_table:
                post_data[translate_key] = translation_table["_"]
    # Retain raw properties for later reference
    post_data["raw_properties"] = mention
    return Post.model_validate(post_data)
