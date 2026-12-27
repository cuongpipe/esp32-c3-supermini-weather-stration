from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, Response
from pydantic import BaseModel
from contextlib import asynccontextmanager
from dotenv import load_dotenv
import os
import requests
from datetime import datetime
import math

# Đọc biến môi trường từ file .env (khi chạy local)
load_dotenv()

# --- CẤU HÌNH TELEGRAM BOT ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

# Biến toàn cục phục vụ hiển thị Dashboard và lưu trữ lịch sử áp suất cho Zambretti
latest_data = {
    "temp_aht": 0.0,
    "humidity_aht": 0.0,
    "temp_bmp": 0.0,
    "pressure_bmp": 0.0,
    "altitude": 0.0,
    "sea_level_pressure": 0.0,
    "forecast": "Đang thu thập dữ liệu chu kỳ đầu...",
    "updated_at": "Chưa có dữ liệu"
}

# Mảng lưu lịch sử áp suất mực nước biển phục vụ Zambretti (Tối đa 18 mẫu ~ 3 tiếng)
PRESSURE_HISTORY = []
MAX_SAMPLES = 18
# Chu kỳ lấy mẫu: 10 phút (600 giây).
SAMPLE_INTERVAL_SECONDS = 600
last_sample_time = None

def send_telegram_notification(message: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        print("[BOT] Chưa cấu hình TELEGRAM_BOT_TOKEN hoặc TELEGRAM_CHAT_ID")
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
        "parse_mode": "Markdown"
    }
    try:
        requests.post(url, json=payload, timeout=5)
    except Exception as e:
        print(f"[BOT] Lỗi kết nối API Telegram: {str(e)}")

# Hàm quy đổi áp suất thực tế về áp suất mực nước biển (QFF)
def get_sea_level_pressure(actual_press, temp, altitude):
    if altitude == 0:
        return actual_press
    return actual_press * math.pow(1 - ((0.0065 * altitude) / (temp + (0.0065 * altitude) + 273.15)), -5.257)

# Thuật toán dự báo thời tiết Zambretti xịn
def calculate_zambretti(current_slp, trend):
    if trend < -0.05:
        z = int(127 - (0.12 * current_slp))
        z = max(1, min(z, 9))
        forecast_map = {
            1: "Thời tiết rất đẹp, ổn định", 2: "Trời đẹp, ít mây",
            3: "Thời tiết thay đổi, có thể hướng tốt", 4: "Trời trong, sắp có mưa xuyên mây",
            5: "Thời tiết âm u, dễ có mưa giông", 6: "Thời tiết xấu, sắp có mưa to",
            7: "Thời tiết rất bất ổn, mưa lâm thâm", 8: "Mưa giông kéo dài",
            9: "Giông bão lũ quét, rất xấu"
        }
        return forecast_map.get(z, "Áp thấp hung dữ")
    elif trend > 0.05:
        z = int(185 - (0.18 * current_slp))
        z = max(1, min(z, 10))
        forecast_map = {
            1: "Thời tiết sắp cực đẹp, quang đãng", 2: "Trời tốt, khô ráo",
            3: "Sắp hết mưa, trời hửng nắng", 4: "Thời tiết ổn định, cải thiện",
            5: "Trời đẹp nhưng dễ có gió to", 6: "Thời tiết khá ổn, mây rải rác",
            7: "Trời âm u nhưng sẽ quang dần", 8: "Thời tiết bất ổn, đang khá lên",
            9: "Trời âm u, có mưa lâm thâm rồi thôi", 10: "Giông bão sắp qua, trời đang tốt lên"
        }
        return forecast_map.get(z, "Thời tiết cải thiện")
    else:
        z = int(144 - (0.14 * current_slp))
        z = max(1, min(z, 10))
        forecast_map = {
            1: "Thời tiết rất đẹp, không đổi", 2: "Trời đẹp, ổn định",
            3: "Thời tiết ổn định, mây nhẹ", 4: "Mây thay đổi, trời âm u",
            5: "Trời mưa lâm thâm rải rác", 6: "Dễ có mưa, thời tiết ảm đạm",
            7: "Trời xấu, mưa đều", 8: "Mưa nhiều nơi",
            9: "Mưa kèm giông gió nhẹ", 10: "Thời tiết xấu, lạnh lẽo"
        }
        return forecast_map.get(z, "Ít biến động")

@asynccontextmanager
async def lifespan(app: FastAPI):
    startup_time = datetime.now().strftime("%H:%M:%S - %d/%m/%Y")

    startup_message = (
        "🚀 *[SERVER IOT] THÔNG BÁO ONLINE* 🚀\n\n"
        "🟢 Máy chủ FastAPI đã khởi động thành công trên Cloud!\n"
        f"📅 *Thời gian:* `{startup_time}`\n"
        "📡 *Trạng thái:* Đang tích hợp thuật toán Zambretti VIP..."
    )
    send_telegram_notification(startup_message)
    yield

app = FastAPI(lifespan=lifespan)

class WeatherData(BaseModel):
    temp_aht: float
    humidity_aht: float
    temp_bmp: float
    pressure_bmp: float
    altitude: float = 0.0  # Giá trị mặc định để tránh lỗi 422 nếu ESP32 không gửi trường này

# =================================================================
# 1. TRANG CHỦ (/) -> TRẢ VỀ TRANG TRẮNG HOÀN TOÀN CODE 200
# =================================================================
@app.get("/")
@app.head("/")
def read_root(request: Request):
    return Response(content="", media_type="text/plain", status_code=200)

# =================================================================
# 2. ROUTER XUẤT API DẠNG JSON THÔ (/api)
# =================================================================
@app.get("/api")
def get_json_api():
    return {
        "status": "online",
        "device": "ESP32-C3 Super Mini Client",
        "data": latest_data,
        "history_samples_count": len(PRESSURE_HISTORY)
    }

# =================================================================
# 3. ĐƯỜNG DẪN /api/weather -> NHẬN GÓI POST TỪ ESP32-C3
# =================================================================
@app.post("/api/weather")
def receive_weather_data(data: WeatherData):
    global latest_data, PRESSURE_HISTORY, last_sample_time

    current_time = datetime.now()
    time_str = current_time.strftime("%H:%M:%S - %d/%m/%Y")

    current_slp = round(get_sea_level_pressure(data.pressure_bmp, data.temp_aht, data.altitude), 2)

    if last_sample_time is None or (current_time - last_sample_time).total_seconds() >= SAMPLE_INTERVAL_SECONDS:
        last_sample_time = current_time
        PRESSURE_HISTORY.append(current_slp)
        if len(PRESSURE_HISTORY) > MAX_SAMPLES:
            PRESSURE_HISTORY.pop(0)

    if len(PRESSURE_HISTORY) >= 3:
        trend = current_slp - PRESSURE_HISTORY[0]
        forecast_result = calculate_zambretti(current_slp, trend)
    else:
        trend = 0.0
        forecast_result = calculate_zambretti(current_slp, trend) + " (Đang tối ưu xu hướng...)"

    latest_data = {
        "temp_aht": data.temp_aht,
        "humidity_aht": data.humidity_aht,
        "temp_bmp": data.temp_bmp,
        "pressure_bmp": data.pressure_bmp,
        "altitude": data.altitude,
        "sea_level_pressure": current_slp,
        "forecast": forecast_result,
        "updated_at": time_str
    }

    telegram_message = (
        "🔔 *[TRẠM KHÍ TƯỢNG IOT] CẬP NHẬT* 🔔\n\n"
        f"🌡️ *Nhiệt độ (AHT20):* `{data.temp_aht}` °C\n"
        f"💧 *Độ ẩm (AHT20):* `{data.humidity_aht}` %\n"
        f"🎈 *Áp suất khí quyển:* `{data.pressure_bmp}` hPa\n"
        f"🌊 *Áp suất mực nước biển:* `{current_slp}` hPa\n"
        f"⛰️ *Độ cao ước tính:* `{data.altitude}` m\n"
        f"🔮 *DỰ BÁO THỜI TIẾT:* `[ {forecast_result} ]`\n\n"
        f"🕒 _Cập nhật lúc: {time_str}_"
    )
    send_telegram_notification(telegram_message)

    return {
        "status": "success",
        "current_captured": latest_data
    }

# =================================================================
# 4. TRANG QUẢN TRỊ (/admin) -> XEM GIAO DIỆN HTML ĐẸP MẮT
# =================================================================
@app.get("/admin", response_class=HTMLResponse)
def read_admin():
    html_content = f"""
    <!DOCTYPE html>
    <html lang="vi">
    <head>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <title>Hệ Thống Giám Sát Khí Tượng - Admin</title>
        <script src="https://cdn.jsdelivr.net/npm/@tailwindcss/browser@4"></script>
    </head>
    <body class="bg-slate-900 text-slate-100 min-h-screen flex flex-col items-center justify-center p-4">
        <div class="w-full max-w-2xl bg-slate-800 rounded-2xl shadow-xl border border-slate-700 p-6">
            <div class="flex items-center justify-between border-b border-slate-700 pb-4 mb-6">
                <h1 class="text-xl md:text-2xl font-bold text-emerald-400 flex items-center gap-2">
                    📊 Trạm Giám Sát Môi Trường IoT
                </h1>
                <span class="px-3 py-1 text-xs font-semibold text-emerald-400 bg-emerald-500/10 rounded-full animate-pulse">Live</span>
            </div>
            
            <div class="bg-indigo-950/40 border border-indigo-500/30 rounded-xl p-4 mb-6 text-center">
                <p class="text-xs text-indigo-400 font-bold tracking-wider mb-1">DỰ BÁO THỜI TIẾT ZAMBRETTI</p>
                <p class="text-xl font-black text-amber-300">🔮 {latest_data['forecast']}</p>
            </div>
            
            <div class="grid grid-cols-1 md:grid-cols-2 gap-4 mb-6">
                <div class="bg-slate-900/50 rounded-xl p-4 border border-slate-700/50">
                    <h2 class="text-sm font-medium text-slate-400 mb-2">CẢM BIẾN AHT20</h2>
                    <div class="space-y-2">
                        <div class="flex justify-between items-center"><span class="text-slate-500">Nhiệt độ:</span><span class="font-bold text-lg text-amber-400">{latest_data['temp_aht']} °C</span></div>
                        <div class="flex justify-between items-center"><span class="text-slate-500">Độ ẩm:</span><span class="font-bold text-lg text-cyan-400">{latest_data['humidity_aht']} %</span></div>
                    </div>
                </div>

                <div class="bg-slate-900/50 rounded-xl p-4 border border-slate-700/50">
                    <h2 class="text-sm font-medium text-slate-400 mb-2">CẢM BIẾN BMP280</h2>
                    <div class="space-y-2">
                        <div class="flex justify-between items-center"><span class="text-slate-500">Áp suất thực:</span><span class="font-bold text-slate-300">{latest_data['pressure_bmp']} hPa</span></div>
                        <div class="flex justify-between items-center"><span class="text-slate-500">Áp suất biển (QFF):</span><span class="font-bold text-lg text-indigo-400">{latest_data['sea_level_pressure']} hPa</span></div>
                    </div>
                </div>
            </div>

            <div class="bg-slate-900/80 rounded-xl p-4 border border-slate-700 mb-6 flex justify-between items-center">
                <div>
                    <p class="text-sm text-slate-400 font-medium">ĐỘ CAO ƯỚC TÍNH</p>
                    <p class="text-xs text-slate-500 mt-0.5">Tính dựa trên áp suất thực tế khí quyển</p>
                </div>
                <span class="text-3xl font-black text-emerald-400">{latest_data['altitude']} <span class="text-sm font-normal text-slate-400">m</span></span>
            </div>

            <div class="flex flex-col sm:flex-row justify-between items-center gap-2 text-xs text-slate-500 pt-2 border-t border-slate-700/50">
                <p>🤖 Device: ESP32-C3 Super Mini Client</p>
                <p>⏱️ Đồng bộ cuối: <span class="text-slate-400 font-mono">{latest_data['updated_at']}</span></p>
            </div>
        </div>
        <script>
            setTimeout(() => {{ window.location.reload(); }}, 15000);
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html_content)

if __name__ == "__main__":
    import uvicorn
    render_port = int(os.environ.get("PORT", 80))
    uvicorn.run(app, host="0.0.0.0", port=render_port)