#!/usr/bin/env python3
"""Однократный сбор новых проектов kwork.ru и отправка в Telegram (для cron)."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import sys
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import aiohttp
from dotenv import load_dotenv
from kwork import Kwork
from kwork.schema import WantWorker

log = logging.getLogger("kwork-monitor")

STATE_VERSION = 1
STATE_RETENTION_DAYS = 90
DESCRIPTION_LIMIT = 400
TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"


@dataclass(frozen=True)
class Settings:
    kwork_login: str
    kwork_password: str
    telegram_bot_token: str
    telegram_chat_id: str
    categories_ids: list[int]
    price_from: int | None
    price_to: int | None
    hiring_from: int | None
    initial_send: bool
    state_file: Path
    proxy: str | None
    kwork_timeout: float
    kwork_retry_max_attempts: int

    @classmethod
    def from_env(cls) -> Settings:
        load_dotenv()

        missing = [
            name
            for name, value in (
                ("KWORK_LOGIN", os.getenv("KWORK_LOGIN")),
                ("KWORK_PASSWORD", os.getenv("KWORK_PASSWORD")),
                ("TELEGRAM_BOT_TOKEN", os.getenv("TELEGRAM_BOT_TOKEN")),
                ("TELEGRAM_CHAT_ID", os.getenv("TELEGRAM_CHAT_ID")),
            )
            if not value
        ]
        if missing:
            raise SystemExit(f"Не заданы переменные окружения: {', '.join(missing)}")

        categories_raw = os.getenv("KWORK_CATEGORIES", "").strip()
        categories_ids = (
            [int(x.strip()) for x in categories_raw.split(",") if x.strip()]
            if categories_raw
            else []
        )

        return cls(
            kwork_login=os.environ["KWORK_LOGIN"],
            kwork_password=os.environ["KWORK_PASSWORD"],
            telegram_bot_token=os.environ["TELEGRAM_BOT_TOKEN"],
            telegram_chat_id=os.environ["TELEGRAM_CHAT_ID"],
            categories_ids=categories_ids,
            price_from=_parse_int("KWORK_PRICE_FROM"),
            price_to=_parse_int("KWORK_PRICE_TO"),
            hiring_from=_parse_int("KWORK_HIRING_FROM"),
            initial_send=os.getenv("INITIAL_SEND", "false").lower() in ("1", "true", "yes"),
            state_file=Path(os.getenv("STATE_FILE", "data/seen_projects.json")),
            proxy=os.getenv("KWORK_PROXY") or None,
            kwork_timeout=float(os.getenv("KWORK_TIMEOUT", "30")),
            kwork_retry_max_attempts=int(os.getenv("KWORK_RETRY_MAX_ATTEMPTS", "3")),
        )


def _parse_int(name: str) -> int | None:
    raw = os.getenv(name)
    if not raw:
        return None
    return int(raw)


def load_state(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}

    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        log.warning("Не удалось прочитать %s: %s — начинаем с пустого состояния", path, exc)
        return {}

    if not isinstance(data, dict):
        return {}

    projects = data.get("projects", {})
    if not isinstance(projects, dict):
        return {}

    return {str(k): str(v) for k, v in projects.items()}


def save_state(path: Path, projects: dict[str, str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": STATE_VERSION,
        "updated_at": datetime.now(UTC).isoformat(),
        "projects": projects,
    }
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def prune_state(projects: dict[str, str], retention_days: int = STATE_RETENTION_DAYS) -> dict[str, str]:
    cutoff = datetime.now(UTC) - timedelta(days=retention_days)
    kept: dict[str, str] = {}

    for project_id, seen_at in projects.items():
        try:
            seen_dt = datetime.fromisoformat(seen_at)
            if seen_dt.tzinfo is None:
                seen_dt = seen_dt.replace(tzinfo=UTC)
        except ValueError:
            continue
        if seen_dt >= cutoff:
            kept[project_id] = seen_at

    return kept


def project_url(project_id: int) -> str:
    return f"https://kwork.ru/projects/{project_id}"


def format_project_message(project: WantWorker) -> str:
    title = html.escape(project.title or "Без названия")
    price = f"{project.price:,}".replace(",", " ") if project.price is not None else "—"
    offers = project.offers if project.offers is not None else "—"
    username = html.escape(project.username or "—")

    lines = [
        "🆕 <b>Новый проект на Kwork</b>",
        "",
        f"<b>{title}</b>",
        "",
        f"💰 {price} ₽  ·  📨 {offers} откликов",
    ]

    if project.user_hired_percent is not None:
        lines.append(f"👤 {username}  ·  нанято {project.user_hired_percent}%")
    else:
        lines.append(f"👤 {username}")

    if project.description:
        description = html.escape(project.description.strip())
        if len(description) > DESCRIPTION_LIMIT:
            description = description[: DESCRIPTION_LIMIT - 1] + "…"
        lines.extend(["", description])

    if project.id is not None:
        lines.extend(["", f'🔗 <a href="{project_url(project.id)}">Открыть проект</a>'])

    return "\n".join(lines)


async def send_telegram_message(
    session: aiohttp.ClientSession,
    *,
    bot_token: str,
    chat_id: str,
    text: str,
) -> None:
    url = TELEGRAM_API.format(token=bot_token)
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }

    async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
        body = await resp.text()
        if resp.status != 200:
            raise RuntimeError(f"Telegram API {resp.status}: {body[:500]}")


async def fetch_projects(api: Kwork, settings: Settings) -> list[WantWorker]:
    projects = await api.get_projects(
        categories_ids=settings.categories_ids,
        price_from=settings.price_from,
        price_to=settings.price_to,
        hiring_from=settings.hiring_from,
        page=1,
    )
    return [p for p in projects if p.id is not None]


async def run(settings: Settings) -> int:
    seen = prune_state(load_state(settings.state_file))
    is_first_run = not seen

    kwork_kwargs: dict[str, object] = {
        "login": settings.kwork_login,
        "password": settings.kwork_password,
        "timeout": settings.kwork_timeout,
        "retry_max_attempts": settings.kwork_retry_max_attempts,
    }
    if settings.proxy:
        kwork_kwargs["proxy"] = settings.proxy

    now = datetime.now(UTC).isoformat()
    sent = 0
    marked = 0

    async with Kwork(**kwork_kwargs) as api, aiohttp.ClientSession() as http:
        me = await api.get_me()
        log.info("Kwork: авторизован как %s", me.username)

        projects = await fetch_projects(api, settings)
        log.info("Получено проектов: %d", len(projects))

        for project in projects:
            assert project.id is not None
            key = str(project.id)

            if key in seen:
                continue

            if is_first_run and not settings.initial_send:
                seen[key] = now
                marked += 1
                continue

            message = format_project_message(project)
            await send_telegram_message(
                http,
                bot_token=settings.telegram_bot_token,
                chat_id=settings.telegram_chat_id,
                text=message,
            )
            seen[key] = now
            sent += 1
            log.info("Отправлено: [%s] %s", project.id, project.title)

            # Небольшая пауза, чтобы не упереться в лимиты Telegram
            await asyncio.sleep(0.3)

        if is_first_run and not settings.initial_send and marked:
            log.info(
                "Первый запуск: %d проектов сохранены без отправки (INITIAL_SEND=false)",
                marked,
            )

    save_state(settings.state_file, seen)
    log.info("Готово: отправлено %d, всего найдено %d", sent, len(seen))
    return 0


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    try:
        settings = Settings.from_env()
        raise SystemExit(asyncio.run(run(settings)))
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except Exception:
        log.exception("Ошибка выполнения")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
