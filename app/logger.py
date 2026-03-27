import logging

GREEN = "\033[92m"
RED = "\033[91m"
RESET = "\033[0m"


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def log_success(logger: logging.Logger, msg: str, *args):
    logger.info(f"{GREEN}✔ {msg}{RESET}", *args)


def log_error(logger: logging.Logger, msg: str, *args, exc_info=True):
    logger.error(f"{RED}✘ {msg}{RESET}", *args, exc_info=exc_info)
