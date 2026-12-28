from __future__ import annotations

import logging
import math
import os
import sqlite3
import threading
import html
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

import requests
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, Response
from pydantic import BaseModel, Field

load_dotenv()

# ---------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
DATABASE_PATH = os.getenv("DATABASE_PATH", "weather_history.sqlite3")
STATION_ALTITUDE_M = float(os.getenv("STATION_ALTITUDE_M", "0.0"))
GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-20b")
GROQ_API_URL = "https://api.groq.com/openai/v1/chat/completions"
AI_REFRESH_SECONDS = 3600
AI_EARLY_REFRESH_SECONDS = 1800
AI_ANALYSIS_MAX_TOKENS = 110
AI_CHAT_MAX_TOKENS = 180

# ESP32 compatibility: same POST fields, same endpoints and original keys.
SAMPLE_INTERVAL_SECONDS = 600
HISTORY_RETENTION_DAYS = 14
MIN_TREND_POINTS = 3
TELEGRAM_MIN_INTERVAL_SECONDS = 60 * 60
TELEGRAM_PRESSURE_ALERT_HPA = 2.0

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger("weather-server")
db_lock = threading.Lock()
state_lock = threading.Lock()
ai_lock = threading.Lock()
ai_last_call: Optional[datetime] = None
ai_last_signature: Optional[tuple] = None
ai_total_tokens = 0

latest_data = {
    "temp_aht": 0.0,
    "humidity_aht": 0.0,
    "temp_bmp": 0.0,
    "pressure_bmp": 0.0,
    "altitude": STATION_ALTITUDE_M,
    "sea_level_pressure": 0.0,
    "forecast": "Đang thu thập dữ liệu chu kỳ đầu...",
    "updated_at": "Chưa có dữ liệu",
    "pressure_trend_1h": None,
    "pressure_trend_3h": None,
    "pressure_trend_6h": None,
    "humidity_trend_1h": None,
    "forecast_confidence": 0,
    "forecast_basis": "Chưa đủ dữ liệu",
    "data_quality": "Chưa có dữ liệu",
    "ai_analysis": "Chưa có phân tích AI",
    "ai_updated_at": None,
    "ai_status": "Chưa cấu hình",
    "ai_tokens_last": 0,
    "ai_tokens_total": 0,
}

last_telegram_time: Optional[datetime] = None
last_telegram_forecast: Optional[str] = None
last_telegram_pressure: Optional[float] = None


class WeatherData(BaseModel):
    temp_aht: float = Field(ge=-50, le=80)
    humidity_aht: float = Field(ge=0, le=100)
    temp_bmp: float = Field(ge=-50, le=85)
    pressure_bmp: float = Field(gt=300, lt=1200)
    altitude: float = Field(default=0.0, ge=-500, le=9000)


class ChatRequest(BaseModel):
    question: str = Field(min_length=2, max_length=500)


# ---------------------------------------------------------------------
# DATABASE: persistent timestamped history; safe to reuse across restarts.
# ---------------------------------------------------------------------
def db_connect():
    conn = sqlite3.connect(DATABASE_PATH, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


def init_database():
    with db_lock, db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS weather_samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                pressure_slp REAL NOT NULL,
                humidity REAL NOT NULL,
                temperature REAL NOT NULL
            )
        """)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_weather_timestamp "
            "ON weather_samples(timestamp)"
        )
        conn.execute("""
            CREATE TABLE IF NOT EXISTS ai_cache (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                signature TEXT NOT NULL,
                analysis TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                tokens_last INTEGER NOT NULL DEFAULT 0,
                tokens_total INTEGER NOT NULL DEFAULT 0
            )
        """)
        conn.execute(
            "DELETE FROM weather_samples WHERE timestamp < ?",
            ((datetime.now(timezone.utc) - timedelta(days=HISTORY_RETENTION_DAYS)).isoformat(),),
        )


def load_recent_history(hours: int = 7):
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    with db_lock, db_connect() as conn:
        rows = conn.execute(
            """SELECT timestamp, pressure_slp, humidity, temperature
               FROM weather_samples WHERE timestamp >= ?
               ORDER BY timestamp ASC""",
            (cutoff,),
        ).fetchall()
    result = []
    for timestamp, pressure, humidity, temperature in rows:
        try:
            result.append({
                "time": datetime.fromisoformat(timestamp),
                "pressure": float(pressure),
                "humidity": float(humidity),
                "temperature": float(temperature),
            })
        except (TypeError, ValueError):
            continue
    return result


def save_sample(sample_time: datetime, pressure: float, humidity: float, temperature: float):
    with db_lock, db_connect() as conn:
        latest = conn.execute(
            "SELECT timestamp FROM weather_samples ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if latest:
            try:
                last = datetime.fromisoformat(latest[0])
                if (sample_time - last).total_seconds() < SAMPLE_INTERVAL_SECONDS:
                    return False
            except ValueError:
                pass
        conn.execute(
            """INSERT INTO weather_samples(timestamp, pressure_slp, humidity, temperature)
               VALUES (?, ?, ?, ?)""",
            (sample_time.isoformat(), pressure, humidity, temperature),
        )
        cutoff = (sample_time - timedelta(days=HISTORY_RETENTION_DAYS)).isoformat()
        conn.execute("DELETE FROM weather_samples WHERE timestamp < ?", (cutoff,))
    return True


# ---------------------------------------------------------------------
# PRESSURE REDUCTION AND SENSOR QUALITY
# ---------------------------------------------------------------------
def get_sea_level_pressure(actual_press: float, temp_c: float, altitude_m: float) -> float:
    """Approximate station pressure reduction to sea level (hPa).

    Uses the measured near-surface temperature as an approximation. For
    operational meteorology, use a surveyed station elevation and a
    representative mean virtual temperature of the air column.
    """
    if altitude_m == 0:
        return actual_press
    denominator = temp_c + (0.0065 * altitude_m) + 273.15
    if denominator <= 0:
        raise ValueError("Nhiệt độ/độ cao không hợp lệ khi tính QFF")
    base = 1 - ((0.0065 * altitude_m) / denominator)
    if base <= 0:
        raise ValueError("Cơ số tính QFF không hợp lệ")
    return actual_press * math.pow(base, -5.257)


def assess_data_quality(data: WeatherData, slp: float) -> tuple[str, list[str]]:
    warnings = []
    if not 850 <= slp <= 1100:
        warnings.append("Áp suất quy mực biển ngoài khoảng kiểm tra thông thường")
    if data.humidity_aht >= 99:
        warnings.append("Độ ẩm gần bão hòa")
    if abs(data.temp_aht - data.temp_bmp) > 8:
        warnings.append("Hai cảm biến nhiệt độ lệch lớn")
    if data.altitude == 0:
        warnings.append("Độ cao bằng 0: QFF chưa được hiệu chỉnh theo độ cao")
    return ("Cần kiểm tra: " + "; ".join(warnings), warnings) if warnings else ("Dữ liệu hợp lý", [])


# ---------------------------------------------------------------------
# TREND ENGINE: robust least-squares slope over time windows.
# ---------------------------------------------------------------------
def linear_pressure_change(samples: list[dict], hours: float) -> Optional[float]:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    points = []
    for sample in samples:
        t = sample["time"]
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        if t >= cutoff:
            points.append((t.timestamp(), sample["pressure"]))
    if len(points) < MIN_TREND_POINTS:
        return None

    # Avoid extrapolating a short startup history across a much longer window.
    # Require coverage of at least half the requested window.
    observed_hours = (points[-1][0] - points[0][0]) / 3600.0
    if observed_hours < hours * 0.5:
        return None

    # Least-squares slope in hPa/hour, centered for numerical stability.
    x0 = points[0][0]
    xs = [(p[0] - x0) / 3600.0 for p in points]
    ys = [p[1] for p in points]
    x_mean = sum(xs) / len(xs)
    y_mean = sum(ys) / len(ys)
    denominator = sum((x - x_mean) ** 2 for x in xs)
    if denominator <= 1e-9:
        return None
    slope = sum((x - x_mean) * (y - y_mean) for x, y in zip(xs, ys)) / denominator
    return round(slope * hours, 2)  # estimated net change across the named window


def humidity_change(samples: list[dict], hours: float = 1.0) -> Optional[float]:
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    values = []
    for sample in samples:
        t = sample["time"]
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        if t >= cutoff:
            values.append(sample["humidity"])
    if len(values) < MIN_TREND_POINTS:
        return None
    return round(values[-1] - values[0], 1)


def pressure_direction(trend_3h: Optional[float]) -> str:
    if trend_3h is None:
        return "chưa đủ dữ liệu"
    if trend_3h <= -1.5:
        return "giảm nhanh"
    if trend_3h <= -0.5:
        return "đang giảm"
    if trend_3h >= 1.5:
        return "tăng nhanh"
    if trend_3h >= 0.5:
        return "đang tăng"
    return "ít thay đổi"


# ---------------------------------------------------------------------
# FORECAST ENGINE
# ---------------------------------------------------------------------
def calculate_forecast(
    slp: float,
    trend_1h: Optional[float],
    trend_3h: Optional[float],
    trend_6h: Optional[float],
    humidity: float,
    humidity_trend_1h: Optional[float],
    quality_warnings: list[str],
) -> tuple[str, int, str]:
    """Conservative local trend forecast, not a severe-weather warning.

    Zambretti-inspired pressure interpretation is combined with humidity
    and multi-window pressure tendencies. It deliberately avoids claiming
    storm/flood prediction from a barometer alone.
    """
    if trend_3h is None:
        return (
            "Đang thu thập lịch sử áp suất; chưa đủ dữ liệu để dự báo xu hướng",
            10,
            "Cần tối thiểu 3 mẫu trong cửa sổ 3 giờ",
        )

    score = 0.0
    basis = []

    # Pressure tendency: falling pressure generally signals deterioration;
    # rising pressure often signals improvement, but is not deterministic.
    score += max(-3.0, min(3.0, -trend_3h * 0.9))
    basis.append(f"áp suất 3 giờ {trend_3h:+.2f} hPa")

    if trend_1h is not None:
        score += max(-1.0, min(1.0, -trend_1h * 0.35))
        basis.append(f"1 giờ {trend_1h:+.2f} hPa")

    if trend_6h is not None:
        score += max(-1.0, min(1.0, -trend_6h * 0.2))
        basis.append(f"6 giờ {trend_6h:+.2f} hPa")

    if humidity >= 85:
        score += 0.8
        basis.append("độ ẩm cao")
    elif humidity <= 45:
        score -= 0.3
        basis.append("độ ẩm tương đối thấp")

    if humidity_trend_1h is not None and humidity_trend_1h >= 8:
        score += 0.4
        basis.append("độ ẩm đang tăng")

    # Absolute pressure is only a contextual indicator, not a local rain trigger.
    if slp < 1000:
        score += 0.3
        basis.append("áp suất mực biển thấp")
    elif slp > 1020:
        score -= 0.3
        basis.append("áp suất mực biển cao")

    if score >= 2.2:
        forecast = "Xu hướng thời tiết có khả năng xấu đi; theo dõi mưa và gió"
    elif score >= 0.8:
        forecast = "Có dấu hiệu thời tiết kém ổn định hơn"
    elif score <= -2.2:
        forecast = "Xu hướng thời tiết có khả năng cải thiện"
    elif score <= -0.8:
        forecast = "Có dấu hiệu thời tiết ổn định hơn"
    else:
        forecast = "Chưa thấy biến động áp suất đáng kể; xu hướng tương đối ổn định"

    # Confidence is a heuristic data-support score, not a probability.
    confidence = 35
    if trend_1h is not None:
        confidence += 10
    if trend_6h is not None:
        confidence += 15
    if abs((trend_1h or 0) - (trend_3h / 3.0)) < 0.8:
        confidence += 10
    if not quality_warnings:
        confidence += 10
    if len(basis) >= 4:
        confidence += 5
    confidence = max(10, min(85, confidence))
    if quality_warnings:
        confidence = min(confidence, 45)

    return forecast, confidence, "; ".join(basis)


def restore_ai_cache():
    global ai_last_call, ai_last_signature, ai_total_tokens
    with db_lock, db_connect() as conn:
        row = conn.execute(
            "SELECT signature, analysis, updated_at, tokens_last, tokens_total "
            "FROM ai_cache WHERE id = 1"
        ).fetchone()
    if not row:
        return
    try:
        signature, analysis, updated_at, tokens_last, tokens_total = row
        ai_last_signature = tuple(json.loads(signature))
        ai_last_call = datetime.fromisoformat(updated_at).astimezone(timezone.utc)
        ai_total_tokens = int(tokens_total or 0)
        latest_data.update({
            "ai_analysis": analysis,
            "ai_updated_at": updated_at,
            "ai_status": "Đã khôi phục cache",
            "ai_tokens_last": int(tokens_last or 0),
            "ai_tokens_total": ai_total_tokens,
        })
    except (TypeError, ValueError, json.JSONDecodeError):
        logger.warning("[GROQ] Cache AI không hợp lệ; bỏ qua")


def persist_ai_cache(signature: tuple, analysis: str, updated_at: str,
                     tokens_last: int, tokens_total: int):
    with db_lock, db_connect() as conn:
        conn.execute(
            """INSERT INTO ai_cache(id, signature, analysis, updated_at, tokens_last, tokens_total)
               VALUES (1, ?, ?, ?, ?, ?)
               ON CONFLICT(id) DO UPDATE SET
                 signature=excluded.signature, analysis=excluded.analysis,
                 updated_at=excluded.updated_at, tokens_last=excluded.tokens_last,
                 tokens_total=excluded.tokens_total""",
            (json.dumps(signature, ensure_ascii=False), analysis, updated_at,
             tokens_last, tokens_total),
        )


# ---------------------------------------------------------------------
# GROQ AI: compact prompts, strict output budget, cache and async worker.
# ---------------------------------------------------------------------
def groq_chat(messages: list[dict], max_tokens: int) -> tuple[str, int]:
    """Call Groq's OpenAI-compatible endpoint; no SDK dependency required."""
    if not GROQ_API_KEY:
        raise RuntimeError("Thiếu GROQ_API_KEY")
    response = requests.post(
        GROQ_API_URL,
        headers={
            "Authorization": f"Bearer {GROQ_API_KEY}",
            "Content-Type": "application/json",
        },
        json={
            "model": GROQ_MODEL,
            "messages": messages,
            "temperature": 0.2,
            "max_tokens": max_tokens,
            "stream": False,
        },
        timeout=(3, 12),
    )
    response.raise_for_status()
    body = response.json()
    text = body["choices"][0]["message"]["content"].strip()
    usage = body.get("usage") or {}
    tokens = int(usage.get("total_tokens") or 0)
    if not text:
        raise RuntimeError("Groq trả về nội dung rỗng")
    return text[:1200], tokens


def ai_signature(data: dict) -> tuple:
    """Quantize measurements so tiny sensor noise does not trigger an AI call."""
    def q(value, step):
        return None if value is None else round(float(value) / step) * step
    return (
        GROQ_MODEL,
        data.get("forecast"),
        q(data.get("sea_level_pressure"), 0.5),
        q(data.get("pressure_trend_1h"), 0.5),
        q(data.get("pressure_trend_3h"), 0.5),
        q(data.get("pressure_trend_6h"), 0.5),
        q(data.get("humidity_aht"), 5),
        q(data.get("humidity_trend_1h"), 5),
        data.get("data_quality"),
    )


def run_ai_analysis(snapshot: dict):
    global ai_total_tokens
    compact = {
        "T": round(float(snapshot["temp_aht"]), 1),
        "RH": round(float(snapshot["humidity_aht"])),
        "P": round(float(snapshot["sea_level_pressure"]), 1),
        "dP1": snapshot.get("pressure_trend_1h"),
        "dP3": snapshot.get("pressure_trend_3h"),
        "dP6": snapshot.get("pressure_trend_6h"),
        "dRH1": snapshot.get("humidity_trend_1h"),
        "rule": snapshot.get("forecast", ""),
        "quality": snapshot.get("data_quality", ""),
    }
    messages = [
        {
            "role": "system",
            "content": (
                "Bạn là trợ lý diễn giải trạm thời tiết. Chỉ dựa trên JSON cảm biến. "
                "Không tự tạo số liệu, không khẳng định chắc chắn mưa/bão/lũ. "
                "Nêu xu hướng, dấu hiệu bất thường và giới hạn dữ liệu. "
                "Tiếng Việt, tối đa 3 câu ngắn, không lặp lại toàn bộ số liệu."
            ),
        },
        {"role": "user", "content": json.dumps(compact, ensure_ascii=False, separators=(",", ":"))},
    ]
    try:
        result, tokens = groq_chat(messages, AI_ANALYSIS_MAX_TOKENS)
        now_text = datetime.now().astimezone().isoformat(timespec="minutes")
        ai_total_tokens += tokens
        signature = ai_signature(snapshot)
        persist_ai_cache(signature, result, now_text, tokens, ai_total_tokens)
        with state_lock:
            latest_data["ai_analysis"] = result
            latest_data["ai_updated_at"] = now_text
            latest_data["ai_status"] = "Đã cập nhật"
            latest_data["ai_tokens_last"] = tokens
            latest_data["ai_tokens_total"] = ai_total_tokens
    except Exception as exc:
        logger.warning("[GROQ] Phân tích thất bại: %s", exc)
        with state_lock:
            latest_data["ai_status"] = "AI tạm lỗi; đang dùng thuật toán khí tượng"


def maybe_start_ai_analysis(snapshot: dict):
    """At most one worker; first analysis when trends exist, then hourly.
    A material change can refresh after a 30-minute minimum interval.
    """
    global ai_last_call, ai_last_signature
    if not GROQ_API_KEY or snapshot.get("pressure_trend_3h") is None:
        return
    now = datetime.now(timezone.utc)
    signature = ai_signature(snapshot)
    with ai_lock:
        age = (now - ai_last_call).total_seconds() if ai_last_call else None
        due = (
            ai_last_call is None
            or age >= AI_REFRESH_SECONDS
            or (age >= AI_EARLY_REFRESH_SECONDS and signature != ai_last_signature)
        )
        if not due:
            return
        ai_last_call = now
        ai_last_signature = signature
    threading.Thread(
        target=run_ai_analysis,
        args=(dict(snapshot),),
        name="groq-weather-analysis",
        daemon=True,
    ).start()


def ask_weather_ai(question: str, snapshot: dict) -> tuple[str, int]:
    compact = {
        "T": round(float(snapshot.get("temp_aht", 0)), 1),
        "RH": round(float(snapshot.get("humidity_aht", 0))),
        "P": snapshot.get("sea_level_pressure"),
        "dP1": snapshot.get("pressure_trend_1h"),
        "dP3": snapshot.get("pressure_trend_3h"),
        "dP6": snapshot.get("pressure_trend_6h"),
        "dRH1": snapshot.get("humidity_trend_1h"),
        "rule": snapshot.get("forecast"),
        "quality": snapshot.get("data_quality"),
        "AI_note": snapshot.get("ai_analysis"),
    }
    return groq_chat(
        [
            {
                "role": "system",
                "content": (
                    "Trả lời câu hỏi về trạm thời tiết bằng tiếng Việt, ngắn gọn. "
                    "Chỉ dùng dữ liệu được cung cấp; không bịa số liệu hoặc dự báo chắc chắn. "
                    "Nếu thiếu dữ liệu, nói rõ. AI chỉ giải thích, không thay thế cảnh báo chính thức."
                ),
            },
            {"role": "user", "content": "Dữ liệu:" + json.dumps(compact, ensure_ascii=False, separators=(",", ":")) + "\nHỏi:" + question[:500]},
        ],
        AI_CHAT_MAX_TOKENS,
    )


# ---------------------------------------------------------------------
# TELEGRAM: send only meaningful changes or periodic summaries.
# ---------------------------------------------------------------------
def send_telegram_notification(message: str) -> bool:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.info("[BOT] Telegram chưa được cấu hình")
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        response = requests.post(
            url,
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message},
            timeout=5,
        )
        response.raise_for_status()
        return True
    except requests.RequestException:
        logger.exception("[BOT] Không gửi được thông báo Telegram")
        return False


def maybe_notify(forecast: str, slp: float, message: str):
    global last_telegram_time, last_telegram_forecast, last_telegram_pressure
    now = datetime.now(timezone.utc)
    with state_lock:
        changed_forecast = forecast != last_telegram_forecast
        pressure_alert = (
            last_telegram_pressure is not None
            and abs(slp - last_telegram_pressure) >= TELEGRAM_PRESSURE_ALERT_HPA
        )
        due = (
            last_telegram_time is None
            or (now - last_telegram_time).total_seconds() >= TELEGRAM_MIN_INTERVAL_SECONDS
        )
        if not (changed_forecast or pressure_alert or due):
            return
        if send_telegram_notification(message):
            last_telegram_time = now
            last_telegram_forecast = forecast
            last_telegram_pressure = slp


# ---------------------------------------------------------------------
# FASTAPI LIFECYCLE AND ENDPOINTS
# ---------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_database()
    restore_ai_cache()
    if not GROQ_API_KEY:
        latest_data["ai_status"] = "Chưa cấu hình GROQ_API_KEY"
    startup_time = datetime.now().astimezone().strftime("%H:%M:%S - %d/%m/%Y")
    send_telegram_notification(
        "🚀 [SERVER IOT] Máy chủ FastAPI đã khởi động.\n"
        f"Thời gian: {startup_time}\n"
        "Lịch sử cảm biến được lưu bền vững bằng SQLite."
    )
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
@app.head("/")
def read_root():
    return Response(content="", media_type="text/plain", status_code=200)


@app.get("/api")
def get_json_api():
    return {
        "status": "online",
        "device": "ESP32-C3 Super Mini Client",
        "data": latest_data,
        "history_samples_count": len(load_recent_history(hours=HISTORY_RETENTION_DAYS * 24)),
    }


@app.get("/api/history")
def get_history(hours: int = 24):
    hours = max(1, min(hours, HISTORY_RETENTION_DAYS * 24))
    samples = load_recent_history(hours=hours)
    return {
        "hours": hours,
        "count": len(samples),
        "samples": [
            {
                "timestamp": s["time"].isoformat(),
                "sea_level_pressure": s["pressure"],
                "humidity": s["humidity"],
                "temperature": s["temperature"],
            }
            for s in samples
        ],
    }


@app.get("/api/ai-analysis")
def get_ai_analysis():
    return {
        "status": latest_data.get("ai_status"),
        "analysis": latest_data.get("ai_analysis"),
        "updated_at": latest_data.get("ai_updated_at"),
        "tokens_last": latest_data.get("ai_tokens_last", 0),
        "tokens_total": latest_data.get("ai_tokens_total", 0),
        "model": GROQ_MODEL,
    }


@app.post("/api/chat")
def weather_chat(request: ChatRequest):
    if not GROQ_API_KEY:
        raise HTTPException(status_code=503, detail="Máy chủ chưa cấu hình GROQ_API_KEY")
    try:
        answer, tokens = ask_weather_ai(request.question, dict(latest_data))
        return {"answer": answer, "tokens": tokens, "model": GROQ_MODEL}
    except requests.RequestException:
        logger.exception("[GROQ] Chat request thất bại")
        raise HTTPException(status_code=502, detail="Groq AI tạm thời không khả dụng")
    except Exception:
        logger.exception("[GROQ] Chat xử lý thất bại")
        raise HTTPException(status_code=502, detail="Không thể xử lý câu hỏi lúc này")


@app.post("/api/weather")
def receive_weather_data(data: WeatherData):
    global latest_data

    now = datetime.now(timezone.utc)
    local_time = now.astimezone().strftime("%H:%M:%S - %d/%m/%Y")
    effective_altitude = data.altitude if data.altitude != 0 else STATION_ALTITUDE_M
    current_slp = round(
        get_sea_level_pressure(data.pressure_bmp, data.temp_aht, effective_altitude), 2
    )

    quality_text, quality_warnings = assess_data_quality(
        data.model_copy(update={"altitude": effective_altitude}), current_slp
    )
    save_sample(now, current_slp, data.humidity_aht, data.temp_aht)
    history = load_recent_history(hours=7)

    trend_1h = linear_pressure_change(history, 1)
    trend_3h = linear_pressure_change(history, 3)
    trend_6h = linear_pressure_change(history, 6)
    humidity_trend_1h = humidity_change(history, 1)

    forecast, confidence, basis = calculate_forecast(
        current_slp,
        trend_1h,
        trend_3h,
        trend_6h,
        data.humidity_aht,
        humidity_trend_1h,
        quality_warnings,
    )

    new_data = {
        "temp_aht": data.temp_aht,
        "humidity_aht": data.humidity_aht,
        "temp_bmp": data.temp_bmp,
        "pressure_bmp": data.pressure_bmp,
        "altitude": effective_altitude,
        "sea_level_pressure": current_slp,
        "forecast": forecast,
        "updated_at": local_time,
        "pressure_trend_1h": trend_1h,
        "pressure_trend_3h": trend_3h,
        "pressure_trend_6h": trend_6h,
        "humidity_trend_1h": humidity_trend_1h,
        "forecast_confidence": confidence,
        "forecast_basis": basis,
        "data_quality": quality_text,
    }
    with state_lock:
        latest_data.update(new_data)

    maybe_start_ai_analysis(new_data)

    telegram_message = (
        "🔔 [TRẠM KHÍ TƯỢNG IOT] CẬP NHẬT\n\n"
        f"Nhiệt độ AHT20: {data.temp_aht} °C\n"
        f"Độ ẩm AHT20: {data.humidity_aht} %\n"
        f"Áp suất BMP280: {data.pressure_bmp} hPa\n"
        f"Áp suất mực nước biển: {current_slp} hPa\n"
        f"Độ cao: {effective_altitude} m\n"
        f"Dự báo xu hướng: {forecast}\n"
        f"Độ tin cậy dữ liệu: {confidence}/100 (điểm hỗ trợ, không phải xác suất)\n"
        f"Xu hướng áp suất 1h/3h/6h: {trend_1h}/{trend_3h}/{trend_6h} hPa\n"
        f"Chất lượng: {quality_text}\n"
        f"Cơ sở: {basis}\n"
        f"Cập nhật: {local_time}"
    )
    maybe_notify(forecast, current_slp, telegram_message)

    return {"status": "success", "current_captured": new_data}


@app.get("/admin", response_class=HTMLResponse)
def read_admin():
    d = latest_data
    html_content = f"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Trạm Giám Sát Khí Tượng IoT</title>
<script src="https://cdn.tailwindcss.com"></script>
</head>
<body class="bg-slate-950 text-slate-100 min-h-screen p-4">
<main class="max-w-3xl mx-auto bg-slate-900 border border-slate-700 rounded-2xl p-6">
<header class="flex justify-between items-center border-b border-slate-700 pb-4 mb-5">
<h1 class="text-xl font-bold text-emerald-400">📊 Trạm Giám Sát Môi Trường IoT</h1>
<span class="text-xs text-emerald-400">LIVE</span>
</header>
<section class="bg-indigo-950/60 border border-indigo-700 rounded-xl p-4 mb-5">
<p class="text-xs text-indigo-300 font-bold mb-2">DỰ BÁO XU HƯỚNG</p>
<p class="text-xl font-bold text-amber-300">{d['forecast']}</p>
<p class="text-sm text-slate-300 mt-2">Điểm hỗ trợ: {d['forecast_confidence']}/100 · {d['forecast_basis']}</p>
</section>
<section class="grid sm:grid-cols-2 gap-3">
<div class="bg-slate-800 rounded-xl p-4">
<h2 class="text-sm text-slate-400 mb-2">AHT20</h2>
<p>Nhiệt độ: <b>{d['temp_aht']} °C</b></p>
<p>Độ ẩm: <b>{d['humidity_aht']} %</b></p>
<p>Độ ẩm thay đổi 1h: <b>{d['humidity_trend_1h']}</b></p>
</div>
<div class="bg-slate-800 rounded-xl p-4">
<h2 class="text-sm text-slate-400 mb-2">BMP280</h2>
<p>Áp suất trạm: <b>{d['pressure_bmp']} hPa</b></p>
<p>Áp suất mực biển: <b>{d['sea_level_pressure']} hPa</b></p>
<p>Độ cao: <b>{d['altitude']} m</b></p>
</div>
</section>
<section class="bg-slate-800 rounded-xl p-4 mt-3">
<h2 class="text-sm text-slate-400 mb-2">XU HƯỚNG ÁP SUẤT (hPa / cửa sổ)</h2>
<div class="grid grid-cols-3 gap-2 text-center">
<div><p class="text-xs text-slate-400">1 giờ</p><b>{d['pressure_trend_1h']}</b></div>
<div><p class="text-xs text-slate-400">3 giờ</p><b>{d['pressure_trend_3h']}</b></div>
<div><p class="text-xs text-slate-400">6 giờ</p><b>{d['pressure_trend_6h']}</b></div>
</div>
<p class="text-xs text-slate-400 mt-3">Chất lượng dữ liệu: {d['data_quality']}</p>
</section>
<section class="bg-slate-800 rounded-xl p-4 mt-3">
<h2 class="text-sm text-slate-400 mb-2">GROQ AI · DIỄN GIẢI</h2>
<p id="ai-analysis" class="text-sm text-slate-100">{html.escape(str(d.get('ai_analysis', 'Chưa có phân tích AI')))}</p>
<p class="text-xs text-slate-500 mt-2">Trạng thái: {html.escape(str(d.get('ai_status', 'Chưa cấu hình')))} · Cập nhật: {html.escape(str(d.get('ai_updated_at') or 'Chưa có'))}</p>
<p class="text-xs text-slate-500">Token lần gần nhất / tổng phiên: {d.get('ai_tokens_last', 0)} / {d.get('ai_tokens_total', 0)}</p>
</section>
<section class="bg-slate-800 rounded-xl p-4 mt-3">
<h2 class="text-sm text-slate-400 mb-2">HỎI TRỢ LÝ THỜI TIẾT</h2>
<form id="chat-form" class="flex gap-2">
<input id="chat-question" maxlength="500" required placeholder="Ví dụ: Vì sao áp suất đang giảm?" class="min-w-0 flex-1 rounded-lg bg-slate-950 border border-slate-600 px-3 py-2 text-sm">
<button class="rounded-lg bg-emerald-600 px-4 py-2 text-sm font-bold">Hỏi</button>
</form>
<p id="chat-answer" class="text-sm mt-3 whitespace-pre-wrap"></p>
</section>
<footer class="text-xs text-slate-500 border-t border-slate-700 mt-5 pt-3">
<div>Thiết bị: ESP32-C3 Super Mini · Cập nhật: {d['updated_at']}</div>
<div class="mt-1">Dự báo chỉ mang tính xu hướng tham khảo, không thay thế cảnh báo khí tượng chính thức.</div>
</footer>
</main>
<script>
document.getElementById('chat-form').addEventListener('submit', async (e) => {{
  e.preventDefault();
  const q = document.getElementById('chat-question');
  const out = document.getElementById('chat-answer');
  out.textContent = 'Đang phân tích...';
  try {{
    const r = await fetch('/api/chat', {{
      method: 'POST', headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{question: q.value}})
    }});
    const data = await r.json();
    if (!r.ok) throw new Error(data.detail || 'Lỗi kết nối');
    out.textContent = data.answer + ' · ' + data.tokens + ' tokens';
  }} catch (err) {{ out.textContent = 'AI: ' + err.message; }}
}});
setTimeout(() => window.location.reload(), 60000);
</script>
</body>
</html>"""
    return HTMLResponse(content=html_content)


if __name__ == "__main__":
    import uvicorn
    render_port = int(os.environ.get("PORT", 80))
    uvicorn.run(app, host="0.0.0.0", port=render_port)