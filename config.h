#pragma once

// ── WiFi Ayarları ──────────────────────────────────────
#define WIFI_SSID       "wi-fi adınız(SSID)"
#define WIFI_PASSWORD   "wi-fi şifreniz"

// ── Broker Ayarları ────────────────────────────────────
#define MQTT_PORT       1883
#define MAX_CLIENTS     8       // Aynı anda bağlı istemci sayısı
#define MAX_TOPICS      32      // Takip edilecek maksimum topic sayısı
#define MAX_SUBS_PER_TOPIC 8    // Topic başına max abone
#define KEEP_ALIVE_TIMEOUT 120  // saniye (0 = devre dışı)

// ── Güvenlik (isteğe bağlı) ────────────────────────────
// Boş bırakırsanız kimlik doğrulama yapılmaz
#define BROKER_USERNAME ""
#define BROKER_PASSWORD ""

// ── Debug ──────────────────────────────────────────────
#define MQTT_DEBUG      true   // Serial üzerinden log
