#pragma once

#include <Arduino.h>
#include <WiFi.h>
#include "config.h"

// ── MQTT Paket Tipleri ─────────────────────────────────
#define MQTT_CONNECT     0x10
#define MQTT_CONNACK     0x20
#define MQTT_PUBLISH     0x30
#define MQTT_PUBACK      0x40
#define MQTT_SUBSCRIBE   0x80
#define MQTT_SUBACK      0x90
#define MQTT_UNSUBSCRIBE 0xA0
#define MQTT_UNSUBACK    0xB0
#define MQTT_PINGREQ     0xC0
#define MQTT_PINGRESP    0xD0
#define MQTT_DISCONNECT  0xE0

// ── CONNACK Dönüş Kodları ──────────────────────────────
#define CONNACK_ACCEPTED          0x00
#define CONNACK_BAD_PROTOCOL      0x01
#define CONNACK_ID_REJECTED       0x02
#define CONNACK_SERVER_UNAVAIL    0x03
#define CONNACK_BAD_CREDENTIALS   0x04
#define CONNACK_NOT_AUTHORIZED    0x05

struct MQTTClient {
  WiFiClient  socket;
  bool        connected    = false;
  bool        cleanSession = true;
  char        clientId[64] = {0};
  uint32_t    lastActivity = 0;
  uint16_t    keepAlive    = 60;
};

struct TopicSubscription {
  char    topic[128];
  uint8_t clientIndices[MAX_SUBS_PER_TOPIC];
  uint8_t qos[MAX_SUBS_PER_TOPIC];
  uint8_t count = 0;
};

struct RetainedMessage {
  char    topic[128];
  uint8_t payload[128]; // ESP32 RAM'ini yormamak için max 128 byte tuttuk
  uint16_t payloadLen;
  uint8_t qos;
};

class MQTTBroker {
public:
  MQTTBroker(uint16_t port, uint8_t maxClients);
  void begin();
  void loop();

private:
  WiFiServer          _server;
  uint16_t            _port;
  uint8_t             _maxClients;
  MQTTClient          _clients[MAX_CLIENTS];
  TopicSubscription   _topics[MAX_TOPICS];
  uint8_t             _topicCount = 0;
  RetainedMessage     _retainedMessages[MAX_TOPICS];
  uint8_t             _retainedCount = 0;

  // İstemci işlemleri
  void acceptNewClients();
  void processClients();
  void handleClient(uint8_t idx);
  void disconnectClient(uint8_t idx, const char* reason = nullptr);

  // Paket ayrıştırma
  bool  readPacket(uint8_t idx, uint8_t* buf, uint16_t& len);
  void  handleConnect(uint8_t idx, uint8_t* buf, uint16_t len);
  void  handlePublish(uint8_t idx, uint8_t header, uint8_t* buf, uint16_t len);
  void  handleSubscribe(uint8_t idx, uint8_t* buf, uint16_t len);
  void  handleUnsubscribe(uint8_t idx, uint8_t* buf, uint16_t len);
  void  handlePingReq(uint8_t idx);
  void  handleDisconnect(uint8_t idx);

  // Yardımcılar
  uint16_t  readUInt16(uint8_t* buf, uint16_t& pos);
  uint16_t  readString(uint8_t* buf, uint16_t& pos, char* out, uint16_t maxLen);
  void      writeUInt16(uint8_t* buf, uint16_t& pos, uint16_t val);
  uint8_t   decodeRemainingLength(uint8_t* buf, uint16_t& pos, uint32_t& length);
  void      encodeRemainingLength(uint8_t* buf, uint16_t& pos, uint32_t length);

  // Topic yönetimi
  int8_t    findOrCreateTopic(const char* topic);
  void      removeTopic(uint8_t topicIdx);
  bool      topicMatches(const char* filter, const char* topic);
  void      publishToSubscribers(const char* topic, uint8_t* payload,
                                  uint16_t payloadLen, uint8_t qos, bool retain);

  void log(const char* fmt, ...);
  // retained mesaj yönetimi
  void saveRetainedMessage(const char* topic, uint8_t* payload, uint16_t len, uint8_t qos);
  void sendRetainedMessages(uint8_t clientIdx, const char* topicFilter, uint8_t maxQos);
};
