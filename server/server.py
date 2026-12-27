from __future__ import annotations

import logging
import math
import os
import sqlite3
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

import requests
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, Response
from pydantic import BaseModel, Field

load_dotenv()

# ---------------------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------------------
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
DATABASE_PATH = os.getenv("DATABASE_PATH", "weather_history.sqlite3")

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

latest_data = {
    "temp_aht": 0.0,
    "humidity_aht": 0.0,
    "temp_bmp": 0.0,
    "pressure_bmp": 0.0,
    "altitude": 0.0,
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


@app.post("/api/weather")
def receive_weather_data(data: WeatherData):
    global latest_data

    now = datetime.now(timezone.utc)
    local_time = now.astimezone().strftime("%H:%M:%S - %d/%m/%Y")
    current_slp = round(
        get_sea_level_pressure(data.pressure_bmp, data.temp_aht, data.altitude), 2
    )

    quality_text, quality_warnings = assess_data_quality(data, current_slp)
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
        "altitude": data.altitude,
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
        latest_data = new_data

    telegram_message = (
        "🔔 [TRẠM KHÍ TƯỢNG IOT] CẬP NHẬT\n\n"
        f"Nhiệt độ AHT20: {data.temp_aht} °C\n"
        f"Độ ẩm AHT20: {data.humidity_aht} %\n"
        f"Áp suất BMP280: {data.pressure_bmp} hPa\n"
        f"Áp suất mực nước biển: {current_slp} hPa\n"
        f"Độ cao: {data.altitude} m\n"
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
<footer class="text-xs text-slate-500 border-t border-slate-700 mt-5 pt-3">
<div>Thiết bị: ESP32-C3 Super Mini · Cập nhật: {d['updated_at']}</div>
<div class="mt-1">Dự báo chỉ mang tính xu hướng tham khảo, không thay thế cảnh báo khí tượng chính thức.</div>
</footer>
</main>
<script>setTimeout(() => window.location.reload(), 15000);</script>
</body>
</html>"""
    return HTMLResponse(content=html_content)


if __name__ == "__main__":
    import uvicorn
    render_port = int(os.environ.get("PORT", 80))
    uvicorn.run(app, host="0.0.0.0", port=render_port)
