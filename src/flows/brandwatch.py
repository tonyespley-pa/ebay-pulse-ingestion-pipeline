from loguru import logger
from prefect import task

from services.brandwatch import BrandwatchProjectManager
from settings import settings


@task
def clear_queries() -> None:
    logger.info("Clearing all existing queries from the Brandwatch project")
    project_manager = BrandwatchProjectManager(
        settings.BRANDWATCH_USERNAME,
        settings.BRANDWATCH_PASSWORD,
        settings.BRANDWATCH_TOKEN,
        settings.BRANDWATCH_PROJECT,
    )
    project_manager.clear_all_queries()
2