import uuid
from datetime import datetime

from models import Post, POST_ID_NAMESPACE
from tests.conftest import mock_mentions
from src.services.transform import brandwatch_mention_to_post_fields

def test_transform_brandwatch_to_post():
    mentions = mock_mentions()
    assert len(mentions) == 3

    post1_fields = brandwatch_mention_to_post_fields(mentions[0],marketplace="TestMarket")
    post2_fields = brandwatch_mention_to_post_fields(mentions[1],marketplace="TestMarket")
    post3_fields = brandwatch_mention_to_post_fields(mentions[2],marketplace="TestMarket")

    assert post1_fields["author"] == "himajin1"
    assert post1_fields["source"] == "Forums"
    assert post1_fields["country_code"] == "USA"
    assert post1_fields["publication_timestamp"] == "2025-10-16T19:36:00.000+0000"
    assert post1_fields["content"].startswith("Screwed by PayPal, any options?\n\nQuote History\nOriginally Posted By rebel_rifle")
    assert "title" not in post1_fields
    assert post1_fields["url"] == "https://www.ar15.com/forums/general/Screwed-by-PayPal-any-options-/5-2817942/&page=3#i114983387#55b09557c333a8d1748b7f6baf126125"
    assert post1_fields["reach"] == 1021
    assert post1_fields["marketplace"] == "TestMarket"
    assert post1_fields["domain"] == "nytimes"

    assert post2_fields["author"] == "kevinlaikf"
    assert post2_fields["source"] == "Forums"
    assert post2_fields["country_code"] == "oth"
    assert post2_fields["publication_timestamp"] == "2025-10-16T19:35:00.000+0000"
    assert post2_fields["content"].startswith("South Korea bans travel to scam hotspots in Cambodia after student’s death\n\nIt would take time for culture change or awakening..")
    assert "title" not in post2_fields
    assert post2_fields["url"] == "https://forums.hardwarezone.com.sg/threads/south-korea-bans-travel-to-scam-hotspots-in-cambodia-after-students-death.7164123/#post-157603385#6ce3fa4d2685d4b0be9c121a8c060e2b"
    assert post2_fields["reach"] == 1210
    assert post2_fields["domain"] == "other"

    assert post3_fields["author"] == "kevinlaikf"
    assert post3_fields["source"] == "Forums"
    assert post3_fields["country_code"] == "oth"
    assert post3_fields["publication_timestamp"] == "2025-10-16T19:35:00.000+0000"
    assert post3_fields["content"] == ("RT@blabla -It would take time")
    assert "title" not in post3_fields
    assert post3_fields["url"] == "https://forums.hardwarezone.com.sg/threads/south-korea-bans-travel-to-scam-hotspots-in-cambodia-after-students-death.7164123/#post-157603385#6ce3fa4d2685d4b0be9c121a8c060e2b"
    assert post3_fields["reach"] == 1210


def test_create_post_from_brandwatch():
    mention = {
        "author": "me",
        "contentSourceName": "Fediverse",
        "fullText": "some content",
        "countryCode": "NL",
        "date": "2025-07-17T12:34",
        "url": "http://test",
        "reachEstimate": None,
        "domain": "test",
    }
    post = Post.model_validate(
        brandwatch_mention_to_post_fields(mention, "some marketplace")
    )
    assert post.author == "me"
    assert post.source == "Fediverse"
    assert post.content == "some content"
    assert post.domain == "other"
    assert post.reach == 1
    assert post.country_code == "oth"
    assert post.publication_timestamp == datetime(2025, 7, 17, 12, 34)

    expected_post_id = uuid.uuid5(
        POST_ID_NAMESPACE,
        "some content-2025-07-17T12:34-some marketplace",
    )
    assert post.post_id == expected_post_id
