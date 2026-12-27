#include <Arduino.h>
#include <Wire.h>
#include <WiFi.h>
#include <HTTPClient.h>
#include <WiFiClientSecure.h>
#include <Adafruit_AHTX0.h>
#include <Adafruit_BMP280.h>
#include <esp_wifi.h>

// --- THÔNG TIN WIFI & SERVER ---
const char* WIFI_SSID = "MeshD";
const char* WIFI_PASS = "1234567890a";
const String TARGET_BSSID_STR = "8C:DC:02:EB:37:C8";
const uint8_t TARGET_BSSID[] = {0x8C, 0xDC, 0x02, 0xEB, 0x37, 0xC8};

const char* SERVER_URL = "https://esp32-c3-supermini-weather-stration.onrender.com/api/weather";

// Chu kỳ gửi dữ liệu (60000ms = 1 phút)
const unsigned long SEND_INTERVAL_MS = 60000;
unsigned long last_send_time = 0;

#define I2C_SDA 8
#define I2C_SCL 9

Adafruit_AHTX0 aht;
Adafruit_BMP280 bmp;

bool aht_status = false;
bool bmp_status = false;

void connectToWiFi() {
  WiFi.disconnect(true, true);
  delay(200);
  
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);

  // 1. Giảm TX Power chống sụt áp nguồn trên C3 Super Mini
  WiFi.setTxPower(WIFI_POWER_15dBm);

  // 2. Ép chuẩn tương thích 802.11b/g/n
  esp_wifi_set_protocol(WIFI_IF_STA, WIFI_PROTOCOL_11B | WIFI_PROTOCOL_11G | WIFI_PROTOCOL_11N);

  Serial.printf("\n[WiFi] ESP32-C3 dang ket noi toi: %s (Channel: 3)...\n", WIFI_SSID);

  WiFi.begin(WIFI_SSID, WIFI_PASS, 3);

  int attempts = 0;
  while (WiFi.status() != WL_CONNECTED && attempts < 40) {
    delay(500);
    Serial.print(".");
    attempts++;
  }

  if (WiFi.status() == WL_CONNECTED) {
    Serial.println("\n[WiFi] Da ket noi thanh cong!");
    Serial.print("[WiFi] IP: ");
    Serial.println(WiFi.localIP());
    Serial.print("[WiFi] BSSID: ");
    Serial.println(WiFi.BSSIDstr());
    Serial.print("[WiFi] RSSI: ");
    Serial.printf("%d dBm\n", WiFi.RSSI());
  } else {
    Serial.printf("\n[WiFi] Ket noi that bai! Ma trang thai: %d\n", WiFi.status());
  }
}

void sendDataToServer(float t_aht, float h_aht, float t_bmp, float p_bmp) {
  if (WiFi.status() != WL_CONNECTED) {
    connectToWiFi();
    if (WiFi.status() != WL_CONNECTED) return;
  }

  WiFiClientSecure client;
  client.setInsecure();

  HTTPClient http;
  http.begin(client, SERVER_URL);
  http.addHeader("Content-Type", "application/json");

  char json_payload[256];
  snprintf(json_payload, sizeof(json_payload),
    "{\"temp_aht\":%.2f,\"humidity_aht\":%.2f,\"temp_bmp\":%.2f,\"pressure_bmp\":%.2f}",
    t_aht, h_aht, t_bmp, p_bmp
  );

  Serial.println("\n[HTTP] Gui du lieu len Server...");
  int http_code = http.POST(json_payload);

  if (http_code > 0) {
    Serial.printf("[HTTP] Thanh cong: %d\n", http_code);
    String response = http.getString();
    Serial.println("[SERVER TRA VE]: " + response);
  } else {
    Serial.printf("[HTTP] Loi: %s\n", http.errorToString(http_code).c_str());
  }

  http.end();
}

void setup() {
  Serial.begin(115200);
  delay(2000);

  Wire.begin(I2C_SDA, I2C_SCL);
  delay(200);

  // 1. Khởi tạo AHT20
  if (aht.begin(&Wire)) {
    Serial.println("[OK] AHT20 da ket noi!");
    aht_status = true;
  }

  // 2. Khởi tạo BMP280
  if (bmp.begin(0x77, BMP280_CHIPID) || bmp.begin(0x76, BMP280_CHIPID)) {
    Serial.println("[OK] BMP280 da ket noi!");
    bmp_status = true;
  }

  // 3. Cấu hình Forced Mode cho BMP280
  if (bmp_status) {
    bmp.setSampling(
      Adafruit_BMP280::MODE_FORCED,
      Adafruit_BMP280::SAMPLING_X1,
      Adafruit_BMP280::SAMPLING_X4,
      Adafruit_BMP280::FILTER_OFF,
      Adafruit_BMP280::STANDBY_MS_500
    );
  }

  // 4. Kết nối Wi-Fi
  connectToWiFi();
}

void loop() {
  unsigned long current_time = millis();

  if (current_time - last_send_time >= SEND_INTERVAL_MS || last_send_time == 0) {
    last_send_time = current_time;

    float temp_aht = 0.0, hum_aht = 0.0;
    float temp_bmp = 0.0, pres_bmp = 0.0;

    // Đọc AHT20
    if (aht_status) {
      sensors_event_t hum, temp;
      aht.getEvent(&hum, &temp);
      temp_aht = temp.temperature;
      hum_aht = hum.relative_humidity;
    }

    // Đọc BMP280
    if (bmp_status) {
      if (bmp.takeForcedMeasurement()) {
        temp_bmp = bmp.readTemperature();
        pres_bmp = bmp.readPressure() / 100.0F;
      }
    }

    Serial.printf("[SENSOR] AHT: %.2f °C | %.2f %% --- BMP: %.2f °C | %.2f hPa\n",
                  temp_aht, hum_aht, temp_bmp, pres_bmp);

    sendDataToServer(temp_aht, hum_aht, temp_bmp, pres_bmp);
  }

  delay(100);
}