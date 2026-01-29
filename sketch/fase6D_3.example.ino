/*
  ESP32 + RPLidar A1 — Fase 6D-3 (Paso A FIX ROBUSTO)
  - MQTT META (MetaFrameEx 16B) en "lidar/bin"
  - UDP SCAN fragmentado (ScanUdpHeader + puntos)
  - FreeRTOS: RX -> qRev -> PROCESS -> qMeta/qScan -> NET_TX
  - FIX: publica SOLO cuando hay nuevos elementos (xQueueReceive)
  - Anti-duplicado: no publica si seq == último publicado/enviado
*/

#include <Arduino.h>
#include <WiFi.h>
#include <WiFiUdp.h>
#include <PubSubClient.h>
#include <driver/ledc.h>
#include <math.h>

#include "lidar_types.h"   // << CLAVE: tipos antes de prototipos Arduino

// ===================== USER CONFIG =====================
#define WIFI_SSID          "CHANGE_ME"
#define WIFI_PASS          "CHANGE_ME"

#define MQTT_BROKER_IP     "CHANGE_ME" // ej: 10.105.235.19
#define MQTT_BROKER_PORT   1883
#define MQTT_TOPIC_META    "lidar/bin"
#define MQTT_TOPIC_HB      "lidar/hb"

#define UDP_PC_IP          "CHANGE_ME" // ej: 10.105.235.19
#define UDP_SCAN_PORT      5005
#define UDP_LOCAL_PORT     5006

static const uint8_t NODE_REAL = 1;

// ===================== PINS =============================
static const int LIDAR_RX_PIN = 13;
static const int LIDAR_TX_PIN = 4;
static const int MOTOCTL_PIN  = 5;

// ===================== UART =============================
HardwareSerial LIDAR(2);
static const int LIDAR_BAUD = 115200;

// ===================== PWM (LEDC) =======================
#if defined(ESP_IDF_VERSION_MAJOR) && (ESP_IDF_VERSION_MAJOR >= 5)
  #define LEDC_V5 1
#else
  #define LEDC_V5 0
#endif

static inline void ledc_init_channel(int pin, int channel, int freq, int bits){
#if LEDC_V5
  ledcAttachChannel(pin, freq, bits, channel);
#else
  ledcSetup(channel, freq, bits);
  ledcAttachPin(pin, channel);
#endif
}
static inline void ledc_write_value(int ch, int value){
#if LEDC_V5
  ledcWriteChannel(ch, value);
#else
  ledcWrite(ch, value);
#endif
}

static const int PWM_CH   = 2;
static const int PWM_FREQ = 3300;
static const int PWM_RES  = 10;
static const int PWM_MAX  = (1 << PWM_RES) - 1;
static const int SET_DUTY_PCT = 55;

static inline int pctToDuty(int pct){
  pct = constrain(pct, 0, 100);
  return (int) lround((pct/100.0) * PWM_MAX);
}
static void motorSetPct(int pct){
  ledc_write_value(PWM_CH, pctToDuty(pct));
}

// ===================== RPLidar cmds =====================
static const uint8_t CMD_SCAN[2] = {0xA5, 0x20};
static const uint8_t CMD_STOP[2] = {0xA5, 0x25};

static inline void sendCmd(const uint8_t* cmd, size_t len){
  LIDAR.write(cmd, len);
  LIDAR.flush();
}

// ===================== Limits / Fragmentation =============
static const uint16_t MAX_PTS = 900;
static const uint16_t MAX_UDP_BYTES = 1200;
static const uint16_t HDR_SZ = sizeof(ScanUdpHeader);
static const uint16_t PT_SZ  = sizeof(LidarPoint);
static const uint16_t PTS_PER_FRAG =
  (MAX_UDP_BYTES > HDR_SZ) ? ((MAX_UDP_BYTES - HDR_SZ) / PT_SZ) : 1;

// ===================== FreeRTOS queues ====================
static QueueHandle_t qRev  = nullptr; // RevEvent
static QueueHandle_t qMeta = nullptr; // MetaFrameEx
static QueueHandle_t qScan = nullptr; // ScanTxDesc

// ===================== Double buffer points ===============
static LidarPoint scanBuf[2][MAX_PTS];
static volatile uint16_t scanCount[2] = {0,0};

// ===================== MQTT + UDP =========================
WiFiClient espClient;
PubSubClient mqttClient(espClient);
WiFiUDP udp;
IPAddress udpTargetIP;

// ===================== LIDAR state ========================
static float    lastAngle_deg = NAN;
static uint32_t lastRevMs     = 0;
static uint8_t  activeBuf     = 0;

static const float    WRAP_HI_DEG = 350.0f;
static const float    WRAP_LO_DEG = 10.0f;
static const uint16_t MIN_PTS     = 20;

// ===================== sequence ===========================
static uint32_t seq_node1 = 0;

// ===================== Debug counters =====================
#define ENABLE_DBG 1
static volatile uint32_t g_rx_ok=0, g_rx_to=0, g_wraps=0;
static volatile uint32_t g_meta_pub=0, g_scan_sent=0, g_hb_pub=0;
static volatile float g_last_rev=0.0f;
static volatile uint16_t g_last_npts=0;

// ===================== UART helpers =======================
static bool readExact(uint8_t* dst, size_t n, uint32_t timeout_ms) {
  uint32_t t0 = millis();
  size_t i = 0;
  while (i < n) {
    if (LIDAR.available()) {
      dst[i++] = (uint8_t)LIDAR.read();
    } else {
      if (millis() - t0 > timeout_ms) return false;
      vTaskDelay(pdMS_TO_TICKS(1));
    }
  }
  return true;
}

static bool readNodeSync(uint8_t* node, uint32_t timeout_ms){
  uint32_t t0 = millis();
  while (millis() - t0 < timeout_ms) {
    if (LIDAR.available()) {
      uint8_t b0 = (uint8_t)LIDAR.read();
      bool S = (b0 & 0x01);
      bool C = (b0 & 0x02) >> 1;
      bool sync_ok = (C == (!S));
      if (sync_ok) {
        node[0] = b0;
        if (!readExact(node + 1, 4, timeout_ms)) return false;
        return true;
      }
    } else {
      vTaskDelay(pdMS_TO_TICKS(1));
    }
  }
  return false;
}

// ===================== MQTT reconnect (non-blocking) ======
static void mqttReconnectNonBlocking(){
  static uint32_t lastTry = 0;
  if (mqttClient.connected()) return;

  uint32_t now = millis();
  if (now - lastTry < 1500) return;
  lastTry = now;

  String clientId = "Lidar6D-A-";
  clientId += String(random(0xFFFF), HEX);
  mqttClient.connect(clientId.c_str());
}

// ===================== UDP send scan ======================
static void udpSendScan(const ScanTxDesc &sd){
  const uint16_t npts = sd.npts;
  if (npts == 0) return;

  const uint16_t total_frags = (uint16_t)((npts + PTS_PER_FRAG - 1) / PTS_PER_FRAG);

  for (uint16_t fi = 0; fi < total_frags; ++fi) {
    const uint16_t start = (uint16_t)(fi * PTS_PER_FRAG);
    const uint16_t remaining = (uint16_t)(npts - start);
    const uint16_t count = (remaining > PTS_PER_FRAG) ? PTS_PER_FRAG : remaining;
    const uint16_t bytes = (uint16_t)(count * PT_SZ);

    ScanUdpHeader h;
    h.m0 = 'L';
    h.m1 = 'S';
    h.ver = 1;
    h.node_id = NODE_REAL;
    h.seq = sd.seq;
    h.t_ms = sd.t_ms;
    h.npts = npts;
    h.frag_idx = (uint8_t)fi;
    h.frag_cnt = (uint8_t)total_frags;
    h.payload_len = bytes;

    udp.beginPacket(udpTargetIP, UDP_SCAN_PORT);
    udp.write((const uint8_t*)&h, sizeof(h));
    udp.write((const uint8_t*)&scanBuf[sd.buf_idx][start], bytes);
    udp.endPacket();
  }

  g_scan_sent++;
}

// ===================== Task: LIDAR RX =====================
void Task_LIDAR_RX(void *){
  uint8_t node[5];

  for (;;) {
    if (!readNodeSync(node, 200)) {
      g_rx_to++;
      vTaskDelay(pdMS_TO_TICKS(1));
      continue;
    }
    g_rx_ok++;

    const uint8_t b0      = node[0];
    const uint8_t angLSB  = node[1];
    const uint8_t angMSB  = node[2];
    const uint8_t distLSB = node[3];
    const uint8_t distMSB = node[4];

    const bool S = (b0 & 0x01);
    const bool C = (b0 & 0x02) >> 1;
    const bool sync_ok = (C == (!S));
    const uint8_t quality = (uint8_t)(b0 >> 2);

    const uint16_t ang_raw  = ((uint16_t)angMSB << 8) | angLSB;
    const uint16_t angle_q6 = (ang_raw >> 1);
    const float angle_deg   = angle_q6 / 64.0f;

    const uint16_t dist_q2  = ((uint16_t)distMSB << 8) | distLSB;

    if (sync_ok && dist_q2 > 0) {
      uint16_t idx = scanCount[activeBuf];
      if (idx < MAX_PTS) {
        scanBuf[activeBuf][idx].angle_q6 = angle_q6;
        scanBuf[activeBuf][idx].dist_q2  = dist_q2;
        scanBuf[activeBuf][idx].quality  = quality;
        scanCount[activeBuf] = idx + 1;
      }
    }

    bool wrap = false;
    if (!isnan(lastAngle_deg)) {
      if (lastAngle_deg > WRAP_HI_DEG && angle_deg < WRAP_LO_DEG) wrap = true;
    }
    lastAngle_deg = angle_deg;

    if (wrap) {
      g_wraps++;
      const uint32_t now = millis();
      const uint16_t npts = scanCount[activeBuf];

      if (npts >= MIN_PTS) {
        RevEvent ev;
        ev.buf_idx = activeBuf;
        ev.t_ms    = now;
        ev.npts    = npts;
        (void)xQueueSend(qRev, &ev, 0);
      }

      activeBuf ^= 1;
      scanCount[activeBuf] = 0;
    }
  }
}

// ===================== Task: PROCESS ======================
void Task_PROCESS(void *){
  RevEvent ev;

  for (;;) {
    if (xQueueReceive(qRev, &ev, portMAX_DELAY) != pdTRUE) continue;

    float rev_hz = 0.0f;
    if (lastRevMs != 0) {
      const float dt_s = (ev.t_ms - lastRevMs) / 1000.0f;
      if (dt_s > 0.0f) rev_hz = 1.0f / dt_s;
    }
    lastRevMs = ev.t_ms;

    const uint32_t seq = ++seq_node1;

    MetaFrameEx mf;
    mf.node_id = NODE_REAL;
    mf.seq     = seq;
    mf.t_ms    = ev.t_ms;
    mf.rev_hz  = rev_hz;
    mf.npts    = ev.npts;
    mf.duty    = (uint8_t)SET_DUTY_PCT;

    g_last_rev  = rev_hz;
    g_last_npts = ev.npts;

    if (xQueueSend(qMeta, &mf, 0) != pdTRUE) {
      MetaFrameEx dummy;
      (void)xQueueReceive(qMeta, &dummy, 0);
      (void)xQueueSend(qMeta, &mf, 0);
    }

    ScanTxDesc sd;
    sd.buf_idx = ev.buf_idx;
    sd.seq     = seq;
    sd.t_ms    = ev.t_ms;
    sd.npts    = ev.npts;

    if (xQueueSend(qScan, &sd, 0) != pdTRUE) {
      ScanTxDesc dummy;
      (void)xQueueReceive(qScan, &dummy, 0);
      (void)xQueueSend(qScan, &sd, 0);
    }
  }
}

// ===================== Task: NET TX =======================
void Task_NET_TX(void *){
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  WiFi.setSleep(false);

  mqttClient.setServer(MQTT_BROKER_IP, MQTT_BROKER_PORT);

  udp.begin(UDP_LOCAL_PORT);
  udpTargetIP.fromString(UDP_PC_IP);

  uint32_t lastHb = 0;
  uint32_t last_meta_seq_pub  = 0;
  uint32_t last_scan_seq_sent = 0;

  for (;;) {
    if (WiFi.status() != WL_CONNECTED) {
      vTaskDelay(pdMS_TO_TICKS(200));
      continue;
    }

    mqttReconnectNonBlocking();
    mqttClient.loop();

    const uint32_t now = millis();
    if (mqttClient.connected() && (now - lastHb >= 1000)) {
      lastHb = now;
      const uint8_t hb[2] = {'h','b'};
      if (mqttClient.publish(MQTT_TOPIC_HB, hb, sizeof(hb))) g_hb_pub++;
    }

    if (mqttClient.connected()) {
      MetaFrameEx mf;
      while (xQueueReceive(qMeta, &mf, 0) == pdTRUE) {
        if (mf.seq == last_meta_seq_pub) continue;
        if (mqttClient.publish(MQTT_TOPIC_META, (uint8_t*)&mf, sizeof(mf))) {
          g_meta_pub++;
          last_meta_seq_pub = mf.seq;
        }
      }
    } else {
      MetaFrameEx mf;
      while (xQueueReceive(qMeta, &mf, 0) == pdTRUE) { /* drop */ }
    }

    ScanTxDesc sd;
    while (xQueueReceive(qScan, &sd, 0) == pdTRUE) {
      if (sd.seq == last_scan_seq_sent) continue;
      udpSendScan(sd);
      last_scan_seq_sent = sd.seq;
    }

    vTaskDelay(pdMS_TO_TICKS(5));
  }
}

// ===================== Task: DBG ==========================
void Task_DBG(void *){
#if ENABLE_DBG
  for (;;) {
    Serial.printf("[DBG] rx_ok=%lu rx_to=%lu wraps=%lu meta_pub=%lu scan_sent=%lu hb_pub=%lu last_rev=%.3f last_npts=%u PTS_PER_FRAG=%u duty=%u\n",
      (unsigned long)g_rx_ok, (unsigned long)g_rx_to, (unsigned long)g_wraps,
      (unsigned long)g_meta_pub, (unsigned long)g_scan_sent, (unsigned long)g_hb_pub,
      (double)g_last_rev, (unsigned)g_last_npts, (unsigned)PTS_PER_FRAG, (unsigned)SET_DUTY_PCT
    );
    vTaskDelay(pdMS_TO_TICKS(1000));
  }
#else
  vTaskDelete(nullptr);
#endif
}

// ===================== setup/loop =========================
void setup() {
  Serial.begin(921600);
  delay(200);
  Serial.println("\n[ESP32] Fase 6D-3 (Paso A FIX ROBUSTO) - MQTT META + UDP SCAN");

  randomSeed(micros());

  ledc_init_channel(MOTOCTL_PIN, PWM_CH, PWM_FREQ, PWM_RES);
  motorSetPct(SET_DUTY_PCT);
  Serial.printf("[PWM] duty=%d%%\n", SET_DUTY_PCT);

#if defined(ARDUINO_ARCH_ESP32)
  LIDAR.setRxBufferSize(8192);
#endif
  LIDAR.begin(LIDAR_BAUD, SERIAL_8N1, LIDAR_RX_PIN, LIDAR_TX_PIN);
  delay(100);

  sendCmd(CMD_STOP, sizeof(CMD_STOP));
  delay(50);
  while (LIDAR.available()) (void)LIDAR.read();
  sendCmd(CMD_SCAN, sizeof(CMD_SCAN));
  delay(50);

  qRev  = xQueueCreate(8, sizeof(RevEvent));
  qMeta = xQueueCreate(8, sizeof(MetaFrameEx));
  qScan = xQueueCreate(8, sizeof(ScanTxDesc));

  xTaskCreatePinnedToCore(Task_LIDAR_RX, "Task_LIDAR_RX", 4096, nullptr, 20, nullptr, 1);
  xTaskCreatePinnedToCore(Task_PROCESS,  "Task_PROCESS",  4096, nullptr, 16, nullptr, 1);
  xTaskCreatePinnedToCore(Task_NET_TX,   "Task_NET_TX",   6144, nullptr, 12, nullptr, 0);
  xTaskCreatePinnedToCore(Task_DBG,      "Task_DBG",      3072, nullptr,  5, nullptr, 0);

  Serial.println("[SETUP] OK.");
}

void loop() {
  delay(1000);
}
