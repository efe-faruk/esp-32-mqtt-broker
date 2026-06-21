#include "mqtt_broker.h"
#include <stdarg.h>
#include <string.h>

// ──────────────────────────────────────────────────────────
// Kurucu & başlatma
// ──────────────────────────────────────────────────────────

MQTTBroker::MQTTBroker(uint16_t port, uint8_t maxClients)
  : _server(port), _port(port), _maxClients(maxClients) {}

void MQTTBroker::begin() {
  _server.begin();
}

// ──────────────────────────────────────────────────────────
// Ana döngü
// ──────────────────────────────────────────────────────────

void MQTTBroker::loop() {
  acceptNewClients();
  processClients();
}

void MQTTBroker::acceptNewClients() {
  if (!_server.hasClient()) return;

  WiFiClient newClient = _server.accept();
  if (!newClient) return;

  // Boş slot bul
  for (uint8_t i = 0; i < _maxClients; i++) {
    if (!_clients[i].connected && !_clients[i].socket.connected()) {
      _clients[i].socket       = newClient;
      _clients[i].connected    = false;  // CONNECT paketi alınınca true olacak
      _clients[i].lastActivity = millis();
      log("[%d] Yeni TCP bağlantısı: %s",
          i, newClient.remoteIP().toString().c_str());
      return;
    }
  }

  // Yer yok
  log("[-] İstemci kapasitesi dolu, bağlantı reddedildi.");
  newClient.stop();
}

void MQTTBroker::processClients() {
  uint32_t now = millis();

  for (uint8_t i = 0; i < _maxClients; i++) {
    if (!_clients[i].socket.connected()) {
      if (_clients[i].connected) {
        log("[%d] Bağlantı koptu: %s", i, _clients[i].clientId);
        _clients[i].connected = false;
      }
      continue;
    }

    // Keep-alive kontrolü (CONNECT paketi alınmış istemciler için)
    if (_clients[i].connected && _clients[i].keepAlive > 0) {
      uint32_t timeout = (uint32_t)_clients[i].keepAlive * 1500UL; // 1.5x keepAlive
      if (now - _clients[i].lastActivity > timeout) {
        disconnectClient(i, "keep-alive zaman aşımı");
        continue;
      }
    }

    if (_clients[i].socket.available()) {
      handleClient(i);
    }
  }
}

// ──────────────────────────────────────────────────────────
// İstemci paketi işleme
// ──────────────────────────────────────────────────────────

void MQTTBroker::handleClient(uint8_t idx) {
  uint8_t  buf[512];
  uint16_t len = 0;

  if (!readPacket(idx, buf, len)) return;

  uint8_t packetType = buf[0] & 0xF0;
  _clients[idx].lastActivity = millis();

  switch (packetType) {
    case MQTT_CONNECT:     handleConnect(idx, buf, len);                     break;
    case MQTT_PUBLISH:     handlePublish(idx, buf[0], buf, len);             break;
    case MQTT_SUBSCRIBE:   handleSubscribe(idx, buf, len);                   break;
    case MQTT_UNSUBSCRIBE: handleUnsubscribe(idx, buf, len);                 break;
    case MQTT_PINGREQ:     handlePingReq(idx);                               break;
    case MQTT_DISCONNECT:  handleDisconnect(idx);                            break;
    default:
      log("[%d] Bilinmeyen paket tipi: 0x%02X", idx, packetType);
      break;
  }
}

// ──────────────────────────────────────────────────────────
// Paket okuma (fixed header + remaining length + payload)
// ──────────────────────────────────────────────────────────

bool MQTTBroker::readPacket(uint8_t idx, uint8_t* buf, uint16_t& len) {
  WiFiClient& sock = _clients[idx].socket;
  if (sock.available() < 2) return false;

  buf[0] = sock.read(); // fixed header
  uint16_t pos = 1;

  // Remaining length (variable encoding, max 4 bytes)
  uint32_t remaining = 0;
  uint8_t  shift = 0;
  uint8_t  b;
  do {
    // TCP Stream Desync Çözümü: Veri gelene kadar zaman aşımıyla bekle
    uint32_t waitStart = millis();
    while (!sock.available() && (millis() - waitStart < 100)) {
      delay(1);
    }
    
    if (!sock.available()) {
      return false; // Veri gelmedi, zaman aşımı
    }

    b = sock.read();
    buf[pos++] = b;
    remaining |= (uint32_t)(b & 0x7F) << shift;
    shift += 7;
    if (shift > 21) return false; // hatalı uzunluk
  } while (b & 0x80);

  // Payload oku
  uint16_t total = pos + (uint16_t)remaining;
  if (total > 512) {
    log("[%d] Paket çok büyük (%u byte), atlanıyor.", idx, total);
    // Tamponu boşalt
    while (remaining--) {
      if (sock.available()) sock.read();
    }
    return false;
  }

  uint32_t deadline = millis() + 500;
  while (pos < total && millis() < deadline) {
    if (sock.available()) {
      buf[pos++] = sock.read();
    }
  }

  len = pos;
  return (pos == total);
}

// ──────────────────────────────────────────────────────────
// CONNECT
// ──────────────────────────────────────────────────────────

void MQTTBroker::handleConnect(uint8_t idx, uint8_t* buf, uint16_t len) {
  uint16_t pos = 1;
  uint32_t remaining = 0;
  
  // Sabit uzunluk okuma hatası çözümü: Dinamik okuma metodu kullanıldı
  decodeRemainingLength(buf, pos, remaining);

  // Protocol name (MQTT veya MQIsdp)
  char protoName[8] = {0};
  readString(buf, pos, protoName, sizeof(protoName));

  uint8_t protoLevel = buf[pos++]; // 4 = MQTT 3.1.1
  uint8_t connectFlags = buf[pos++];
  uint16_t keepAlive = readUInt16(buf, pos);

  bool cleanSession = (connectFlags & 0x02) != 0;
  bool hasUsername  = (connectFlags & 0x80) != 0;
  bool hasPassword  = (connectFlags & 0x40) != 0;
  bool hasWill      = (connectFlags & 0x04) != 0;

  char clientId[64] = {0};
  readString(buf, pos, clientId, sizeof(clientId));

  // Will (varsa atla)
  char willTopic[128] = {0};
  char willMessage[128] = {0};
  if (hasWill) {
    readString(buf, pos, willTopic, sizeof(willTopic));
    readString(buf, pos, willMessage, sizeof(willMessage));
  }

  char username[64] = {0};
  char password[64] = {0};
  if (hasUsername) readString(buf, pos, username, sizeof(username));
  if (hasPassword) readString(buf, pos, password, sizeof(password));

  // Kimlik doğrulama
  uint8_t returnCode = CONNACK_ACCEPTED;

  if (protoLevel != 4 && protoLevel != 3) {
    returnCode = CONNACK_BAD_PROTOCOL;
  } else if (strlen(BROKER_USERNAME) > 0) {
    if (strcmp(username, BROKER_USERNAME) != 0 ||
        strcmp(password, BROKER_PASSWORD) != 0) {
      returnCode = CONNACK_BAD_CREDENTIALS;
    }
  }

  // Aynı clientId varsa kapat
  if (returnCode == CONNACK_ACCEPTED) {
    for (uint8_t i = 0; i < _maxClients; i++) {
      if (i != idx && _clients[i].connected &&
          strcmp(_clients[i].clientId, clientId) == 0) {
        disconnectClient(i, "aynı clientId ile yeni bağlantı");
        break;
      }
    }
  }

  // CONNACK gönder
  uint8_t connack[4] = { MQTT_CONNACK, 0x02, 0x00, returnCode };
  _clients[idx].socket.write(connack, 4);

  if (returnCode == CONNACK_ACCEPTED) {
    _clients[idx].connected    = true;
    _clients[idx].cleanSession = cleanSession;
    _clients[idx].keepAlive    = keepAlive;
    strncpy(_clients[idx].clientId, clientId, sizeof(_clients[idx].clientId) - 1);
    log("[%d] BAĞLANDI: '%s' (keepAlive=%ds, clean=%d)",
        idx, clientId, keepAlive, cleanSession);
  } else {
    log("[%d] CONNECT reddedildi (kod=%d)", idx, returnCode);
    _clients[idx].socket.stop();
  }
}

// ──────────────────────────────────────────────────────────
// PUBLISH
// ──────────────────────────────────────────────────────────

void MQTTBroker::handlePublish(uint8_t idx, uint8_t header, uint8_t* buf, uint16_t len) {
  uint16_t pos = 1;
  uint32_t remaining = 0;
  decodeRemainingLength(buf, pos, remaining);

  uint8_t qos    = (header >> 1) & 0x03;
  bool    retain = header & 0x01;

  char topicName[128] = {0};
  readString(buf, pos, topicName, sizeof(topicName));

  uint16_t msgId = 0;
  if (qos > 0) {
    msgId = readUInt16(buf, pos);
    // QoS 1 için PUBACK gönder
    if (qos == 1) {
      uint8_t puback[4] = { MQTT_PUBACK, 0x02,
                            (uint8_t)(msgId >> 8), (uint8_t)(msgId & 0xFF) };
      _clients[idx].socket.write(puback, 4);
    }
  }

  uint16_t topicLen = strlen(topicName);
  uint16_t payloadLen = (uint16_t)(remaining - 2 - topicLen - (qos > 0 ? 2 : 0));
  uint8_t* payload = buf + pos;

  log("[%d] PUBLISH topic='%s' qos=%d payloadLen=%d retain=%d",
      idx, topicName, qos, payloadLen, retain);

  // EĞER RETAIN TRUE İSE HAFIZAYA KAYDET
  if (retain) {
    saveRetainedMessage(topicName, payload, payloadLen, qos);
  }

  publishToSubscribers(topicName, payload, payloadLen, qos, retain);
}

// ──────────────────────────────────────────────────────────
// SUBSCRIBE
// ──────────────────────────────────────────────────────────

void MQTTBroker::handleSubscribe(uint8_t idx, uint8_t* buf, uint16_t len) {
  uint16_t pos = 1;
  uint32_t remaining = 0;
  decodeRemainingLength(buf, pos, remaining);
  uint16_t endPos = pos + (uint16_t)remaining;

  uint16_t msgId = readUInt16(buf, pos);

  // SUBACK tamponu
  uint8_t  suback[64];
  uint16_t sbPos = 0;
  suback[sbPos++] = MQTT_SUBACK;
  sbPos++;  // yer tutucu: remaining length
  suback[sbPos++] = (uint8_t)(msgId >> 8);
  suback[sbPos++] = (uint8_t)(msgId & 0xFF);

  while (pos < endPos) {
    char    filter[128] = {0};
    readString(buf, pos, filter, sizeof(filter));
    uint8_t qos = buf[pos++];
    if (qos > 2) qos = 0;

    int8_t tIdx = findOrCreateTopic(filter);
    if (tIdx >= 0) {
      TopicSubscription& ts = _topics[tIdx];
      // Zaten kayıtlı mı?
      bool found = false;
      for (uint8_t k = 0; k < ts.count; k++) {
        if (ts.clientIndices[k] == idx) {
          ts.qos[k] = qos;
          found = true;
          break;
        }
      }
      if (!found && ts.count < MAX_SUBS_PER_TOPIC) {
        ts.clientIndices[ts.count] = idx;
        ts.qos[ts.count]           = qos;
        ts.count++;
      }
      log("[%d] SUBSCRIBE '%s' (qos=%d)", idx, filter, qos);
      suback[sbPos++] = qos; // granted QoS
      sendRetainedMessages(idx, filter, qos);//hafıadaki mesakları göndermek için
    } else {
      suback[sbPos++] = 0x80; // hata
    }
  }

  suback[1] = (uint8_t)(sbPos - 2); // remaining length
  _clients[idx].socket.write(suback, sbPos);
}

// ──────────────────────────────────────────────────────────
// UNSUBSCRIBE
// ──────────────────────────────────────────────────────────

void MQTTBroker::handleUnsubscribe(uint8_t idx, uint8_t* buf, uint16_t len) {
  uint16_t pos = 1;
  uint32_t remaining = 0;
  decodeRemainingLength(buf, pos, remaining);
  uint16_t endPos = pos + (uint16_t)remaining;

  uint16_t msgId = readUInt16(buf, pos);

  while (pos < endPos) {
    char filter[128] = {0};
    readString(buf, pos, filter, sizeof(filter));

    for (uint8_t t = 0; t < _topicCount; t++) {
      if (strcmp(_topics[t].topic, filter) == 0) {
        TopicSubscription& ts = _topics[t];
        for (uint8_t k = 0; k < ts.count; k++) {
          if (ts.clientIndices[k] == idx) {
            // Shift left
            for (uint8_t m = k; m < ts.count - 1; m++) {
              ts.clientIndices[m] = ts.clientIndices[m + 1];
              ts.qos[m]           = ts.qos[m + 1];
            }
            ts.count--;
            log("[%d] UNSUBSCRIBE '%s'", idx, filter);
            break;
          }
        }
        if (ts.count == 0) removeTopic(t);
        break;
      }
    }
  }

  // UNSUBACK
  uint8_t unsuback[4] = { MQTT_UNSUBACK, 0x02,
                           (uint8_t)(msgId >> 8), (uint8_t)(msgId & 0xFF) };
  _clients[idx].socket.write(unsuback, 4);
}

// ──────────────────────────────────────────────────────────
// PINGREQ / DISCONNECT
// ──────────────────────────────────────────────────────────

void MQTTBroker::handlePingReq(uint8_t idx) {
  uint8_t pong[2] = { MQTT_PINGRESP, 0x00 };
  _clients[idx].socket.write(pong, 2);
  log("[%d] PING/PONG", idx);
}

void MQTTBroker::handleDisconnect(uint8_t idx) {
  log("[%d] DISCONNECT alındı: %s", idx, _clients[idx].clientId);
  disconnectClient(idx);
}

void MQTTBroker::disconnectClient(uint8_t idx, const char* reason) {
  if (reason) log("[%d] Bağlantı kesiliyor: %s", idx, reason);

  // Tüm aboneliklerden kaldır
  for (uint8_t t = 0; t < _topicCount; t++) {
    TopicSubscription& ts = _topics[t];
    for (uint8_t k = 0; k < ts.count; k++) {
      if (ts.clientIndices[k] == idx) {
        for (uint8_t m = k; m < ts.count - 1; m++) {
          ts.clientIndices[m] = ts.clientIndices[m + 1];
          ts.qos[m]           = ts.qos[m + 1];
        }
        ts.count--;
        break;
      }
    }
    if (ts.count == 0) {
      removeTopic(t);
      t--; // dizin kaydı
    }
  }

  _clients[idx].socket.stop();
  _clients[idx].connected = false;
  memset(_clients[idx].clientId, 0, sizeof(_clients[idx].clientId));
}

// ──────────────────────────────────────────────────────────
// Mesaj dağıtımı
// ──────────────────────────────────────────────────────────

void MQTTBroker::publishToSubscribers(const char* topic, uint8_t* payload,
                                       uint16_t payloadLen, uint8_t qos, bool retain) {
  for (uint8_t t = 0; t < _topicCount; t++) {
    if (!topicMatches(_topics[t].topic, topic)) continue;

    for (uint8_t k = 0; k < _topics[t].count; k++) {
      uint8_t cIdx = _topics[t].clientIndices[k];
      if (!_clients[cIdx].connected || !_clients[cIdx].socket.connected()) continue;

      uint8_t  grantedQos = min(qos, _topics[t].qos[k]);
      uint16_t topicLen   = strlen(topic);

      // PUBLISH paketi oluştur
      uint8_t  pkt[512];
      uint16_t p = 0;

      uint8_t header = MQTT_PUBLISH | (grantedQos << 1) | (retain ? 1 : 0);
      pkt[p++] = header;

      uint32_t remLen = 2 + topicLen + payloadLen + (grantedQos > 0 ? 2 : 0);
      encodeRemainingLength(pkt, p, remLen);

      writeUInt16(pkt, p, topicLen);
      memcpy(pkt + p, topic, topicLen);
      p += topicLen;

      if (grantedQos > 0) {
        writeUInt16(pkt, p, 1); // msgId = 1 (basit implementasyon)
      }

      memcpy(pkt + p, payload, payloadLen);
      p += payloadLen;

      _clients[cIdx].socket.write(pkt, p);
    }
  }
}

// ──────────────────────────────────────────────────────────
// Topic yönetimi
// ──────────────────────────────────────────────────────────

int8_t MQTTBroker::findOrCreateTopic(const char* topic) {
  for (uint8_t i = 0; i < _topicCount; i++) {
    if (strcmp(_topics[i].topic, topic) == 0) return i;
  }
  if (_topicCount >= MAX_TOPICS) return -1;
  strncpy(_topics[_topicCount].topic, topic, sizeof(_topics[_topicCount].topic) - 1);
  _topics[_topicCount].count = 0;
  return _topicCount++;
}

void MQTTBroker::removeTopic(uint8_t topicIdx) {
  for (uint8_t i = topicIdx; i < _topicCount - 1; i++) {
    _topics[i] = _topics[i + 1];
  }
  _topicCount--;
}

bool MQTTBroker::topicMatches(const char* filter, const char* topic) {
  const char* f = filter;
  const char* t = topic;

  while (*f && *t) {
    if (*f == '+') {
      // Tek seviye wildcard: bir '/' gelinceye kadar atla
      while (*t && *t != '/') t++;
      f++;
    } else if (*f == '#') {
      return true; // çok seviyeli wildcard, geri kalan her şeyle eşleşir
    } else {
      if (*f != *t) return false;
      f++; t++;
    }
  }

  if (*f == '#') return true;
  return (*f == '\0' && *t == '\0');
}

// ──────────────────────────────────────────────────────────
// Yardımcı fonksiyonlar
// ──────────────────────────────────────────────────────────

uint16_t MQTTBroker::readUInt16(uint8_t* buf, uint16_t& pos) {
  uint16_t val = ((uint16_t)buf[pos] << 8) | buf[pos + 1];
  pos += 2;
  return val;
}

uint16_t MQTTBroker::readString(uint8_t* buf, uint16_t& pos, char* out, uint16_t maxLen) {
  uint16_t sLen = readUInt16(buf, pos);
  uint16_t copy = min(sLen, (uint16_t)(maxLen - 1));
  memcpy(out, buf + pos, copy);
  out[copy] = '\0';
  pos += sLen;
  return sLen;
}

void MQTTBroker::writeUInt16(uint8_t* buf, uint16_t& pos, uint16_t val) {
  buf[pos++] = (uint8_t)(val >> 8);
  buf[pos++] = (uint8_t)(val & 0xFF);
}

uint8_t MQTTBroker::decodeRemainingLength(uint8_t* buf, uint16_t& pos, uint32_t& length) {
  length = 0;
  uint8_t shift = 0, bytes = 0;
  uint8_t b;
  do {
    b = buf[pos++];
    length |= (uint32_t)(b & 0x7F) << shift;
    shift += 7;
    bytes++;
  } while ((b & 0x80) && bytes < 4);
  return bytes;
}

void MQTTBroker::encodeRemainingLength(uint8_t* buf, uint16_t& pos, uint32_t length) {
  do {
    uint8_t b = length & 0x7F;
    length >>= 7;
    if (length > 0) b |= 0x80;
    buf[pos++] = b;
  } while (length > 0);
}

void MQTTBroker::log(const char* fmt, ...) {
#if MQTT_DEBUG
  char tmp[128];
  va_list args;
  va_start(args, fmt);
  vsnprintf(tmp, sizeof(tmp), fmt, args);
  va_end(args);
  Serial.println(tmp);
#endif
}


// ──────────────────────────────────────────────────────────
// Retained (Kalıcı) Mesaj Yönetimi
// ──────────────────────────────────────────────────────────

void MQTTBroker::saveRetainedMessage(const char* topic, uint8_t* payload, uint16_t len, uint8_t qos) {
  // Önce bu topic zaten hafızada var mı diye kontrol et
  for (uint8_t i = 0; i < _retainedCount; i++) {
    if (strcmp(_retainedMessages[i].topic, topic) == 0) {
      if (len == 0) {
        // Retain=true ve payload boşsa -> MESAJI SİL
        for (uint8_t j = i; j < _retainedCount - 1; j++) {
          _retainedMessages[j] = _retainedMessages[j + 1];
        }
        _retainedCount--;
        log("[RETAIN] '%s' konusu hafizadan silindi.", topic);
      } else {
        // Varsa -> GÜNCELLE
        _retainedMessages[i].payloadLen = min((uint16_t)128, len);
        memcpy(_retainedMessages[i].payload, payload, _retainedMessages[i].payloadLen);
        _retainedMessages[i].qos = qos;
        log("[RETAIN] '%s' konusu guncellendi.", topic);
      }
      return;
    }
  }

  // Yoksa ve limit dolmadıysa -> YENİ EKLE
  if (len > 0 && _retainedCount < MAX_TOPICS) {
    strncpy(_retainedMessages[_retainedCount].topic, topic, sizeof(_retainedMessages[0].topic) - 1);
    _retainedMessages[_retainedCount].payloadLen = min((uint16_t)128, len);
    memcpy(_retainedMessages[_retainedCount].payload, payload, _retainedMessages[_retainedCount].payloadLen);
    _retainedMessages[_retainedCount].qos = qos;
    _retainedCount++;
    log("[RETAIN] Yeni kayit: '%s'", topic);
  }
}

void MQTTBroker::sendRetainedMessages(uint8_t clientIdx, const char* topicFilter, uint8_t maxQos) {
  for (uint8_t i = 0; i < _retainedCount; i++) {
    // Abone olunan filtre (örn: #) hafızadaki konularla eşleşiyor mu?
    if (topicMatches(topicFilter, _retainedMessages[i].topic)) {
      
      uint8_t grantedQos = min(maxQos, _retainedMessages[i].qos);
      uint16_t topicLen = strlen(_retainedMessages[i].topic);
      uint8_t pkt[512];
      uint16_t p = 0;

      // PUBLISH başlığı: retain bayrağını (0x01) zorunlu olarak 1 yapıyoruz
      uint8_t header = MQTT_PUBLISH | (grantedQos << 1) | 0x01;
      pkt[p++] = header;

      uint32_t remLen = 2 + topicLen + _retainedMessages[i].payloadLen + (grantedQos > 0 ? 2 : 0);
      encodeRemainingLength(pkt, p, remLen);

      writeUInt16(pkt, p, topicLen);
      memcpy(pkt + p, _retainedMessages[i].topic, topicLen);
      p += topicLen;

      if (grantedQos > 0) {
        writeUInt16(pkt, p, 1); // Basit msgId
      }

      memcpy(pkt + p, _retainedMessages[i].payload, _retainedMessages[i].payloadLen);
      p += _retainedMessages[i].payloadLen;

      _clients[clientIdx].socket.write(pkt, p);
      log("[%d] GECMIS MESAJ GONDERILDI (Retained): '%s'", clientIdx, _retainedMessages[i].topic);
    }
  }
}


