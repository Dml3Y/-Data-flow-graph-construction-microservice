import logging
import os
import sys
from logging.handlers import SMTPHandler
from typing import Optional, Dict, Any
from fastapi import Request
import uuid


class ExtraFormatter(logging.Formatter):
    """Форматтер для динамического отображения всех полей из extra"""
    SYSTEM_FIELDS = {'name', 'msg', 'args', 'levelname', 'levelno', 'pathname', 'funcName',
                     'filename', 'module', 'exc_info', 'exc_text', 'stack_info', 'msecs',
                     'lineno', 'created', 'relativeCreated', 'taskName', 'request_id',
                     'thread', 'threadName', 'processName', 'process'}

    def format(self, record):
        # Добавляем все пользовательские поля из extra
        extra_data = {k: v for k, v in record.__dict__.items()
                      if k not in self.SYSTEM_FIELDS}
        extra_str = " ".join([f"[{k}={v}]" for k, v in extra_data.items()])
        record.msg = f"{record.msg} {extra_str}"
        return super().format(record)


class RequestIdFilter(logging.Filter):
    def filter(self, record):
        record.request_id = getattr(record, 'request_id', 'system')
        return True


def setup_logging() -> logging.Logger:
    logger = logging.getLogger("ks_service")
    logger.propagate = False
    log_level = logging.DEBUG if os.getenv('DEBUG') else logging.INFO
    logger.setLevel(log_level)

    formatter = ExtraFormatter(
        '%(asctime)s.%(msecs)03d - %(levelname)s - [%(request_id)s] - [%(funcName)s] - %(name)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    # Console handler with flushing
    class FlushingStreamHandler(logging.StreamHandler):
        def emit(self, record):
            super().emit(record)
            self.flush()

    console_handler = FlushingStreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    console_handler.addFilter(RequestIdFilter())
    logger.addHandler(console_handler)

    # Email handler for errors
    if all(os.getenv(k) for k in ['SMTP_HOST', 'SMTP_FROM', 'SMTP_TO']):
        mail_handler = SMTPHandler(
            mailhost=(os.getenv('SMTP_HOST'), int(os.getenv('SMTP_PORT', 587))),
            fromaddr=os.getenv('SMTP_FROM'),
            toaddrs=os.getenv('SMTP_TO').split(','),
            subject=f'KS Service Errors - {os.getenv("ENV", "dev")}',
            credentials=(os.getenv('SMTP_USER'), os.getenv('SMTP_PASSWORD')),
            secure=()
        )
        mail_handler.setLevel(logging.ERROR)
        mail_handler.setFormatter(formatter)
        logger.addHandler(mail_handler)

    return logger


logger = setup_logging()


def log_startup():
    logger.info("Service initialization", extra={
        "commit": os.getenv("CI_COMMIT_SHORT_SHA", "unknown"),
        "ks_url": os.getenv("KS_SRV_URL"),
        "ks_login": "present" if os.getenv("KS_SRV_LOGIN") else "missing",
        "ks_password": "present" if os.getenv("KS_SRV_PASSWORD") else "missing",
        "log_level": logging.getLevelName(logger.level)
    })


async def log_request_start(request: Request):
    request_id = str(uuid.uuid4())
    request.state.request_id = request_id

    try:
        body = await request.body()
        logger.info(
            "Request started",
            extra={
                "request_id": request_id,
                "method": request.method,
                "path": request.url.path,
                "query": dict(request.query_params),
                "body": body.decode() if body else None
            }
        )
    except Exception as e:
        logger.warning("Failed to log request body",
                       extra={"request_id": request_id, "error": str(e)})
    return request_id


def log_request_end(request_id: str, status_code: int, details: Optional[Dict] = None):
    logger.info("Request completed",
                extra={"request_id": request_id, "status_code": status_code, **details})


def log_api_call(
        request_id: str,
        label: str,
        method: str,
        url: str,
        duration: float,
        status_code: Optional[int] = None,
        error: Optional[str] = None
):
    extra = {
        "request_id": request_id,
        "api_method": method,
        "api_url": url,
        "duration_sec": round(duration, 3)
    }

    if error:
        logger.error(f"API call failed: {label}",
                     extra={**extra, "error": error, "status_code": status_code})
    else:
        logger.debug(f"API call: {label}",
                     extra={**extra, "status_code": status_code})