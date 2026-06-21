/*
 * ESP32 Lightweight MQTT Broker
 * ==============================
 * Desteklenen MQTT paket tipleri:
 *   CONNECT, CONNACK, SUBSCRIBE, SUBACK,
 *   PUBLISH, PINGREQ, PINGRESP, DISCONNECT
 *
 * Konfigürasyon için config.h dosyasını düzenleyin.
 */

#include <WiFi.h>
#include "config.h"
#include "mqtt_broker.h"

MQTTBroker broker(MQTT_PORT, MAX_CLIENTS);

void setup() {
  Serial.begin(115200);
  delay(500);

  Serial.println("\n=== ESP32 MQTT Broker ===");

  // WiFi bağlantısı
  WiFi.mode(WIFI_STA);
  WiFi.disconnect(true);   // eski bağlantıyı temizle
  delay(1000);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  Serial.println(WIFI_SSID);
  Serial.println(WIFI_PASSWORD);
  int retry = 0;
  while (WiFi.status() != WL_CONNECTED && retry < 20) {
    delay(500);
    Serial.print(".");
    retry++;
  }

  if (WiFi.status() != WL_CONNECTED) {
    Serial.println("\nWiFi BAĞLANTI HATASI!");
    Serial.printf("Status kodu: %d\n", WiFi.status());
    // 0=IDLE, 1=NO_SSID, 3=CONNECTED, 4=CONNECT_FAIL, 6=DISCONNECTED
    while(true) delay(1000); // takılı kal, yeniden yükle
  }
  Serial.print("WiFi bağlanıyor");
  while (WiFi.status() != WL_CONNECTED) {
    delay(500);
    Serial.print(".");
  }

  Serial.println("\nWiFi bağlandı!");
  Serial.print("IP Adresi: ");
  Serial.println(WiFi.localIP());
  Serial.printf("MQTT Broker başlatılıyor -> port %d\n", MQTT_PORT);

  broker.begin();
  Serial.println("Broker hazır. Bağlantılar bekleniyor...");
}

void loop() {
  broker.loop();
}
