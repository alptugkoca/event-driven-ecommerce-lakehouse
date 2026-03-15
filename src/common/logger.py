# Logging Helper

import logging 

def get_logger(name: str):
    """
    Create a standardized logger instance,

    this logger is used across all pipeline layers (Bronze, Silver, Gold)

    """

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    #Prevent duplicate handlers in Spark executors

    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            "%(asctime)s | %(name)s | %(levelname)s | %(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger

