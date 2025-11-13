import re


def _create_artifact_key_base(marketplace: str, batch_nr: int) -> str:

    safe_marketplace = re.sub(
        "[^a-z0-9-]",
        "",
        marketplace.lower(),
    )
    return (
        f"tag-embed-"
        f"{safe_marketplace}-"
        f"{batch_nr}-"
    )
