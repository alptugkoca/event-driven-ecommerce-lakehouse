import os
import logging
from pathlib import Path
from dotenv import load_dotenv

# 1. PROJECT ROOT RESOLUTION (ROBUST)

def get_project_root() -> Path:
    """
    Resolve project root safely for:
    - scripts
    - VS Code
    - notebooks
    - Spark jobs
    """
    env_root = os.getenv("PROJECT_ROOT")
    if env_root:
        return Path(env_root).resolve()

    return Path(__file__).resolve().parents[2]


PROJECT_ROOT = get_project_root()

# 2. LOAD ENVIRONMENT VARIABLES

ENV_PATH = PROJECT_ROOT / ".env"
load_dotenv(dotenv_path=ENV_PATH)

# 3. CONFIG CLASS (SINGLE SOURCE OF TRUTH)

class Config:
    """Central configuration for the entire project"""

    # ---- ENVIRONMENT ----
    ENV = os.getenv("APP_ENV", "dev").lower()  # dev | test | prod

    # ---- PATHS ----
    DATA_DIR = PROJECT_ROOT / "data"
    LOGS_DIR = PROJECT_ROOT / "logs"

    RAW_DIR = DATA_DIR / "raw"
    BRONZE_DIR = DATA_DIR / "bronze"
    SILVER_DIR = DATA_DIR / "silver"
    GOLD_DIR   = DATA_DIR / "gold"

    # ---- DATABASE ----
    DB_NAME = os.getenv("DB_NAME", "app_database.db")
    DB_PATH = DATA_DIR / DB_NAME

    # ---- LOGGING ----
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
    LOG_FILE = LOGS_DIR / "app.log"


# 4. CREATE FOLDERS (SAFE SIDE EFFECTS)

if Config.ENV != "prod":
    for folder in [
        Config.DATA_DIR,
        Config.LOGS_DIR,
        Config.BRONZE_DIR,
        Config.SILVER_DIR,
        Config.GOLD_DIR,
    ]:
        folder.mkdir(parents=True, exist_ok=True)

# 5. LOGGING INITIALIZATION (IDEMPOTENT)

def setup_logging():
    root_logger = logging.getLogger()

    # Prevent duplicate handlers
    if root_logger.handlers:
        return

    logging.basicConfig(
        level=getattr(logging, Config.LOG_LEVEL, logging.INFO),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.FileHandler(Config.LOG_FILE),
            logging.StreamHandler(),
        ],
    )

setup_logging()

logger = logging.getLogger("app")
logger.info(
    "Config loaded | ENV=%s | PROJECT_ROOT=%s",
    Config.ENV,
    PROJECT_ROOT
)