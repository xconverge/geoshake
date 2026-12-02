// GeoShake DIY — seismometer with a live web interface
// Copyright (C) 2024-2026 Appflows Teknoloji A.S.
// SPDX-License-Identifier: GPL-3.0-or-later
//
// Everything geoshake_diy does, plus a dashboard the device serves itself.
// Join the same Wi-Fi, open http://geoshake-diy.local (or the IP the serial
// monitor prints) and watch the ground move in real time.
//
// Two design decisions worth knowing:
//
// 1. The sensor runs on its own core. Sampling sits in a high-priority task
//    pinned to core 1; Wi-Fi and HTTP live on core 0. A web request can take
//    tens of milliseconds, which at 104 Hz would drop several samples — and a
//    seismic detector that stops sampling while someone loads a page is not a
//    detector. Pinning keeps the two apart.
//
// 2. HTTP and MQTT run in separate tasks on core 0. Only the sensor task
//    accesses SPI and the detector. MQTT receives copies via nonblocking queues.
// 3. Wi-Fi and MQTT credentials come from the existing secrets.h.
//    No open setup AP is started. The web UI is intended for a trusted LAN.

#include <WiFi.h>
#include <WebServer.h>
#include <ESPmDNS.h>
#include <MQTT.h>
#include <ArduinoJson.h>
#include "secrets.h"
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include <freertos/queue.h>
#include <SPI.h>
#include <cstring>

#include "stalta.h"
#include "golden.h"
#include "lsm6_spi.h"
#include "web_page.h"

using namespace geoshake;

// ---- wiring (run spi_probe if unsure) --------------------------------------
#define PIN_SCLK 12
#define PIN_MOSI 11
#define PIN_MISO 13
static const int CS_PINS[] = {9};
static const int SENSOR_COUNT = sizeof(CS_PINS) / sizeof(CS_PINS[0]);

#define HOSTNAME  "geoshake-diy"

// ---- shared state (written by the sensor task, read by the web task) --------
static const int  LIVE_CAP = 512;         // ~5 s of scrollback at 104 Hz
static const int  TRIG_CAP = 12;          // detections kept in RAM
static const int  TRIG_WAVE = 220;        // ~2 s of waveform per detection

struct LiveSample { float x, y, z, ratio; };
struct TriggerRec {
  uint32_t id;
  uint32_t millisAt;
  float ratio, pga;
  LiveSample wave[TRIG_WAVE];
  int waveLen;
};

static LiveSample liveBuf[LIVE_CAP];
static volatile uint32_t liveSeq = 0;     // total samples ever produced

static TriggerRec triggers[TRIG_CAP];
static volatile int trigCount = 0;        // total detections (may exceed TRIG_CAP)

static portMUX_TYPE dataMux = portMUX_INITIALIZER_UNLOCKED;

// Scalars the dashboard shows. Written by the sensor task only.
static volatile float  gRatio = 0, gNoise = 0, gRate = 0;
static volatile bool   gArmed = false, gFiring = false;
static volatile int    gWarmPct = 0;
static volatile uint32_t gLastFireMs = 0;

static Lsm6Spi sensors;
static WebServer server(80);
static bool goldenOk = false;
static int  sensorsFound = 0;
static String partName = "—";

// Pending capture: after a trigger we keep filling its waveform for a while.
static int capturingIdx = -1;
static int captureLeft = 0;

// ---- MQTT / Home Assistant -------------------------------------------------

static WiFiClient net;
static MQTTClient mqttClient(2048);

static const char* MQTT_CLIENT_ID = "geoshake";
static const char* MQTT_STATUS_TOPIC = "geoshake/status";
static const char* MQTT_EVENT_TOPIC = "geoshake/event";
static const char* MQTT_AVAILABILITY_TOPIC = "geoshake/availability";
static const char* MQTT_SHAKING_TOPIC = "geoshake/shaking";

struct MqttSample {
  double ax, ay, az;
  double ratio;
  double noise;
  double rate;
  double pga;
  uint32_t triggers;
  uint32_t uptime;
  bool armed;
};

static QueueHandle_t mqttStatusQueue = nullptr;
static QueueHandle_t mqttEventQueue = nullptr;

static double lastPga = 0.0;

static bool mqttPublishSample(
    const char* topic,
    const MqttSample& sample,
    bool retained) {

  StaticJsonDocument<512> doc;

  doc["Uptime"] = sample.uptime;
  doc["ax"] = sample.ax;
  doc["ay"] = sample.ay;
  doc["az"] = sample.az;
  doc["ratio"] = sample.ratio;
  doc["noise"] = sample.noise;
  doc["rate"] = sample.rate;
  doc["pga"] = sample.pga;
  doc["triggers"] = sample.triggers;
  doc["armed"] = sample.armed;

  char payload[512];
  serializeJson(doc, payload, sizeof(payload));

  return mqttClient.publish(topic, payload, retained, 0);
}

// Register a Home Assistant entity through MQTT discovery.
static bool mqttDiscover(
    const char* component,
    const char* key,
    const char* name,
    const char* unit,
    const char* icon,
    const char* stateTopic,
    const char* valueTemplate,
    int offDelay = 0) {

  StaticJsonDocument<1024> doc;

  doc["name"] = name;
  doc["unique_id"] = String("geoshake_") + key;
  doc["state_topic"] = stateTopic;
  doc["availability_topic"] = MQTT_AVAILABILITY_TOPIC;
  doc["payload_available"] = "online";
  doc["payload_not_available"] = "offline";
  doc["icon"] = icon;

  if (strlen(valueTemplate) > 0) {
    doc["value_template"] = valueTemplate;
  }

  if (strcmp(component, "sensor") == 0) {
    if (strlen(unit) > 0) {
      doc["unit_of_measurement"] = unit;
    }

    doc["state_class"] = "measurement";
    doc["expire_after"] = 30;
  }

  if (strcmp(component, "binary_sensor") == 0) {
    doc["payload_on"] = "ON";
    doc["payload_off"] = "OFF";

    if (offDelay > 0) {
      doc["off_delay"] = offDelay;
      doc["device_class"] = "vibration";
    }
  }

  JsonObject device = doc.createNestedObject("device");
  JsonArray identifiers = device.createNestedArray("identifiers");

  identifiers.add("geoshake_diy");

  device["name"] = "GeoShake";
  device["manufacturer"] = "GeoShake DIY";
  device["model"] = "ESP32-S3 + LSM6DS3";

  char topic[160];
  snprintf(topic, sizeof(topic),
    "homeassistant/%s/geoshake/%s/config",
    component, key);

  char payload[1024];
  serializeJson(doc, payload, sizeof(payload));

  return mqttClient.publish(topic, payload, true, 1);
}

static bool mqttPublishDiscovery() {
  bool ok = true;

  ok &= mqttDiscover(
    "sensor", "ax", "Acceleration X",
    "m/s²", "mdi:axis-x-arrow",
    MQTT_STATUS_TOPIC, "{{ value_json.ax }}");

  ok &= mqttDiscover(
    "sensor", "ay", "Acceleration Y",
    "m/s²", "mdi:axis-y-arrow",
    MQTT_STATUS_TOPIC, "{{ value_json.ay }}");

  ok &= mqttDiscover(
    "sensor", "az", "Acceleration Z",
    "m/s²", "mdi:axis-z-arrow",
    MQTT_STATUS_TOPIC, "{{ value_json.az }}");

  ok &= mqttDiscover(
    "sensor", "ratio", "STA/LTA Ratio",
    "", "mdi:chart-line",
    MQTT_STATUS_TOPIC, "{{ value_json.ratio }}");

  ok &= mqttDiscover(
    "sensor", "noise", "Noise Floor",
    "m/s²", "mdi:waveform",
    MQTT_STATUS_TOPIC, "{{ value_json.noise }}");

  ok &= mqttDiscover(
    "sensor", "rate", "Sampling Rate",
    "Hz", "mdi:speedometer",
    MQTT_STATUS_TOPIC, "{{ value_json.rate }}");

  ok &= mqttDiscover(
    "sensor", "pga", "Last PGA",
    "m/s²", "mdi:earthquake",
    MQTT_STATUS_TOPIC, "{{ value_json.pga }}");

  ok &= mqttDiscover(
    "sensor", "triggers", "Trigger Count",
    "", "mdi:counter",
    MQTT_STATUS_TOPIC, "{{ value_json.triggers }}");

  ok &= mqttDiscover(
    "sensor", "uptime", "Uptime",
    "s", "mdi:clock-outline",
    MQTT_STATUS_TOPIC, "{{ value_json.Uptime }}");

  ok &= mqttDiscover(
    "binary_sensor", "armed", "Detector Armed",
    "", "mdi:shield-check",
    MQTT_STATUS_TOPIC,
    "{{ 'ON' if value_json.armed else 'OFF' }}");

  ok &= mqttDiscover(
    "binary_sensor", "shaking", "Shaking Detected",
    "", "mdi:earthquake",
    MQTT_SHAKING_TOPIC, "", 10);

  return ok;
}

// Networking runs on Core 0, independently of seismic sampling.
static void mqttTask(void* parameter) {

  mqttClient.begin(MQTT_HOST, net);
  mqttClient.setOptions(30, true, 1000);

  mqttClient.setWill(
    MQTT_AVAILABILITY_TOPIC,
    "offline", true, 1);

  bool discoveryPublished = false;

  for (;;) {

    if (WiFi.status() != WL_CONNECTED) {
      discoveryPublished = false;
      vTaskDelay(pdMS_TO_TICKS(1000));
      continue;
    }

    if (!mqttClient.connected()) {

      discoveryPublished = false;

      Serial.println(F("[MQTT] Connecting..."));

      if (!mqttClient.connect(MQTT_CLIENT_ID)) {
        Serial.println(F("[MQTT] Connection failed"));
        vTaskDelay(pdMS_TO_TICKS(3000));
        continue;
      }

      Serial.println(F("[MQTT] Connected"));

      Serial.print(F("[WiFi] IP address: "));
      Serial.println(WiFi.localIP());
    }

    if (!mqttClient.loop()) {
      vTaskDelay(pdMS_TO_TICKS(1000));
      continue;
    }

    if (!discoveryPublished) {
      discoveryPublished = mqttPublishDiscovery();

      if (!discoveryPublished) {
        vTaskDelay(pdMS_TO_TICKS(1000));
        continue;
      }

      mqttClient.publish(
        MQTT_SHAKING_TOPIC, "OFF", false, 0);

      mqttClient.publish(
        MQTT_AVAILABILITY_TOPIC, "online", true, 1);

      Serial.println(F("[MQTT] Discovery published"));
    }

    MqttSample sample;

    // Events are prioritized over ordinary telemetry.
    if (xQueuePeek(mqttEventQueue, &sample, 0) == pdTRUE) {

      bool published = mqttPublishSample(
        MQTT_EVENT_TOPIC, sample, false);

      if (published) {
        mqttClient.publish(
          MQTT_SHAKING_TOPIC, "ON", false, 1);

        xQueueReceive(mqttEventQueue, &sample, 0);
      }
    }

    // Publish the latest one-second status update.
    if (xQueueReceive(mqttStatusQueue, &sample, 0) == pdTRUE) {
      mqttPublishSample(MQTT_STATUS_TOPIC, sample, true);
    }

    vTaskDelay(pdMS_TO_TICKS(20));
  }
}


// ============================ sensor task (core 1) ==========================

static void sensorTask(void *) {
  StaltaState det = initStalta();
  uint32_t rateStart = millis(), rateSamples = 0;
  uint32_t lastStatusMs = millis();

  for (;;) {
    if (!sensors.sampleReady()) { vTaskDelay(1); continue; }

    double s0[3], s1[3];
    const bool ok0 = sensors.read(0, s0);
    const bool ok1 = (SENSOR_COUNT > 1) ? sensors.read(1, s1) : false;
    if (!ok0 && !ok1) { vTaskDelay(1); continue; }

    double buf[12];
    if (ok0 && ok1)  expandTwoSensors(s0, s1, buf);
    else if (ok0)    expandSingleSensor(s0[0], s0[1], s0[2], buf);
    else             expandSingleSensor(s1[0], s1[1], s1[2], buf);

    const StaltaResult r = staltaStep(det, buf);

    const double ax = (buf[0] + buf[3] + buf[6] + buf[9]) / 4.0;
    const double ay = (buf[1] + buf[4] + buf[7] + buf[10]) / 4.0;
    const double az = (buf[2] + buf[5] + buf[8] + buf[11]) / 4.0;
    // High-pass state doubles as the DC estimate — subtract it so the page
    // shows ground motion instead of a flat 9.81 offset.
    const LiveSample smp = { (float)(ax - det.dc[0]), (float)(ay - det.dc[1]),
                             (float)(az - det.dc[2]), (float)r.ratio };

    portENTER_CRITICAL(&dataMux);
    liveBuf[liveSeq % LIVE_CAP] = smp;
    liveSeq++;

    if (r.fired) {
      const int slot = trigCount % TRIG_CAP;
      triggers[slot].id = trigCount + 1;
      triggers[slot].millisAt = millis();
      triggers[slot].ratio = r.ratio;
      triggers[slot].pga = r.pga;
      triggers[slot].waveLen = 0;
      trigCount++;
      capturingIdx = slot;
      captureLeft = TRIG_WAVE;
    }
    if (capturingIdx >= 0 && captureLeft > 0) {
      TriggerRec &t = triggers[capturingIdx];
      if (t.waveLen < TRIG_WAVE) t.wave[t.waveLen++] = smp;
      if (--captureLeft == 0) capturingIdx = -1;
    }
    portEXIT_CRITICAL(&dataMux);

    gRatio = r.ratio;
    gNoise = sqrt(det.lta);
    gArmed = det.count >= STALTA_PARAMS.warmupSamples;
    gFiring = det.triggered;
    gWarmPct = gArmed ? 100 : (int)(100.0 * det.count / STALTA_PARAMS.warmupSamples);
    if (r.fired) gLastFireMs = millis();

    rateSamples++;
    const uint32_t now = millis();
    if (now - rateStart >= 3000) {
      gRate = rateSamples * 1000.0f / (now - rateStart);
      rateStart = now; rateSamples = 0;
    }

    if (r.fired) {
      lastPga = r.pga;
      const MqttSample event = {ax, ay, az, r.ratio, sqrt(det.lta),
        gRate, lastPga, (uint32_t)trigCount, (uint32_t)(now / 1000), gArmed};
      if (mqttEventQueue) xQueueSend(mqttEventQueue, &event, 0);
    }

    if (now - lastStatusMs >= 1000) {
      lastStatusMs = now;
      const MqttSample status = {ax, ay, az, r.ratio, sqrt(det.lta),
        gRate, lastPga, (uint32_t)trigCount, (uint32_t)(now / 1000), gArmed};
      if (mqttStatusQueue) xQueueOverwrite(mqttStatusQueue, &status);
    }
  }
}

// ============================== HTTP handlers ===============================

static void sendProgmem(const char *page) {
  server.sendHeader("Cache-Control", "no-store");
  server.send_P(200, "text/html", page);
}

static void handleRoot() { sendProgmem(PAGE_MAIN); }

static void handleLive() {
  const uint32_t since = server.hasArg("since") ? strtoul(server.arg("since").c_str(), nullptr, 10) : 0;

  // Copy out under the lock, format outside it — JSON building is slow and the
  // sensor task must never wait on it.
  LiveSample out[192];
  int n = 0;
  uint32_t seqNow, nextSeq;
  portENTER_CRITICAL(&dataMux);
  seqNow = liveSeq;
  uint32_t from = since;
  if (seqNow > LIVE_CAP && from < seqNow - LIVE_CAP) from = seqNow - LIVE_CAP;  // client fell behind
  if (from > seqNow) from = seqNow;                                            // device rebooted
  while (from < seqNow && n < 192) out[n++] = liveBuf[from++ % LIVE_CAP];
  nextSeq = from;
  portEXIT_CRITICAL(&dataMux);

  String j;
  j.reserve(220 + n * 34);
  j += "{\"seq\":"; j += nextSeq;
  j += ",\"ratio\":"; j += String(gRatio, 2);
  j += ",\"noise\":"; j += String(gNoise, 5);
  j += ",\"rate\":"; j += String(gRate, 1);
  j += ",\"trigs\":"; j += trigCount;
  j += ",\"armed\":"; j += (gArmed ? "true" : "false");
  j += ",\"firing\":"; j += (gFiring ? "true" : "false");
  j += ",\"warm\":"; j += gWarmPct;
  j += ",\"thr\":"; j += String(STALTA_PARAMS.trigger, 0);
  j += ",\"up\":"; j += (millis() / 1000);
  j += ",\"rssi\":"; j += WiFi.RSSI();
  j += ",\"sensors\":"; j += sensorsFound;
  j += ",\"golden\":"; j += (goldenOk ? "true" : "false");
  j += ",\"part\":\""; j += partName;
  j += "\",\"ip\":\""; j += WiFi.localIP().toString();
  j += "\",\"s\":[";
  for (int i = 0; i < n; i++) {
    if (i) j += ',';
    j += '['; j += String(out[i].x, 4);
    j += ','; j += String(out[i].y, 4);
    j += ','; j += String(out[i].z, 4);
    j += ','; j += String(out[i].ratio, 2);
    j += ']';
  }
  j += "]}";

  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json", j);
}

static void handleTriggers() {
  struct Meta { uint32_t id, millisAt; float ratio, pga; };
  Meta records[TRIG_CAP];
  portENTER_CRITICAL(&dataMux);
  const int total = trigCount;
  const int keep = total < TRIG_CAP ? total : TRIG_CAP;
  for (int i = 0; i < keep; i++) {
    const TriggerRec &t = triggers[(total - keep + i) % TRIG_CAP];
    records[i] = {t.id, t.millisAt, t.ratio, t.pga};
  }
  portEXIT_CRITICAL(&dataMux);
  const uint32_t now = millis();
  String j = "[";
  for (int i = 0; i < keep; i++) {
    if (i) j += ',';
    j += "{\"id\":"; j += records[i].id;
    j += ",\"age\":"; j += (now - records[i].millisAt) / 1000;
    j += ",\"ratio\":"; j += String(records[i].ratio, 2);
    j += ",\"pga\":"; j += String(records[i].pga, 4);
    j += '}';
  }
  j += "]";
  server.sendHeader("Cache-Control", "no-store");
  server.send(200, "application/json", j);
}

static void handleTriggerCsv() {
  const uint32_t want = server.hasArg("id") ? strtoul(server.arg("id").c_str(), nullptr, 10) : 0;
  // Only the HTTP task uses this scratch buffer; avoid a large stack allocation.
  static LiveSample snapshot[TRIG_WAVE];
  int count = 0;
  portENTER_CRITICAL(&dataMux);
  for (int i = 0; i < TRIG_CAP; i++) {
    if (want && triggers[i].id == want) {
      count = triggers[i].waveLen;
      memcpy(snapshot, triggers[i].wave, count * sizeof(LiveSample));
      break;
    }
  }
  portEXIT_CRITICAL(&dataMux);
  if (!count) { server.send(404, "text/plain", "no such trigger"); return; }
  String csv = "i,ax,ay,az,ratio\n";
  csv.reserve(count * 40 + 32);
  for (int i = 0; i < count; i++) {
    const LiveSample &s = snapshot[i];
    csv += i; csv += ',';
    csv += String(s.x, 4); csv += ',';
    csv += String(s.y, 4); csv += ',';
    csv += String(s.z, 4); csv += ',';
    csv += String(s.ratio, 3); csv += '\n';
  }
  server.sendHeader("Content-Disposition",
                    "attachment; filename=geoshake-trigger-" + String(want) + ".csv");
  server.send(200, "text/csv", csv);
}

// HTTP has its own task so broker connection attempts cannot block the UI.
static void webTask(void *) {
  bool started = false;
  bool wasOnline = false;
  for (;;) {
    const bool online = WiFi.status() == WL_CONNECTED;
    if (online && !wasOnline) {
      Serial.print(F("[Web] http://")); Serial.println(WiFi.localIP());
      if (MDNS.begin(HOSTNAME)) {
        MDNS.addService("http", "tcp", 80);
        Serial.println(F("[Web] http://geoshake-diy.local"));
      }
      if (!started) { server.begin(); started = true; }
    } else if (!online && wasOnline) {
      MDNS.end();
    }
    wasOnline = online;
    if (online && started) server.handleClient();
    vTaskDelay(1);
  }
}

void setup() {
  Serial.begin(115200);
  delay(400);
  Serial.println();
  Serial.println(F("GeoShake DIY — web interface"));
  Serial.println(F("============================"));

  Serial.print(F("Golden vector self-test ... "));
  goldenOk = (goldenSelfTest() == 0);
  if (!goldenOk) {
    Serial.println(F("FAILED — refusing to run a detector we can't trust."));
    while (true) delay(1000);
  }
  Serial.println(F("PASS"));

  Serial.print(F("Sensors ... "));
  sensorsFound = sensors.begin(PIN_SCLK, PIN_MISO, PIN_MOSI, CS_PINS, SENSOR_COUNT);
  if (sensorsFound == 0) {
    Serial.println(F("NONE FOUND — run spi_probe to check the wiring."));
    while (true) delay(1000);
  }

  partName = sensors.present(0)
    ? sensors.partName(0)
    : sensors.partName(1);

Serial.printf("Found %d of %d sensors\n",
              sensorsFound, SENSOR_COUNT);

for (int i = 0; i < SENSOR_COUNT; i++) {
  Serial.printf(
    "  Sensor %d: CS=GPIO%d WHO_AM_I=0x%02X %s\n",
    i + 1,
    CS_PINS[i],
    sensors.whoami(i),
    sensors.partName(i)
  );
}

  mqttStatusQueue = xQueueCreate(1, sizeof(MqttSample));
  mqttEventQueue = xQueueCreate(8, sizeof(MqttSample));
  if (!mqttStatusQueue || !mqttEventQueue) {
    Serial.println(F("[MQTT] Queue allocation failed"));
  }

  server.on("/", handleRoot);
  server.on("/api/live", handleLive);
  server.on("/api/triggers", handleTriggers);
  server.on("/api/trigger", handleTriggerCsv);

  // Start sampling even if the network is unavailable.
  if (xTaskCreatePinnedToCore(sensorTask, "sensor", 4096, nullptr, 3, nullptr, 1) != pdPASS) {
    Serial.println(F("[Sensor] Task creation failed"));
    while (true) delay(1000);
  }

  WiFi.persistent(false);
  WiFi.mode(WIFI_STA);
  WiFi.setHostname(HOSTNAME);
  WiFi.setSleep(false);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

  if (xTaskCreatePinnedToCore(webTask, "web", 12288, nullptr, 1, nullptr, 0) != pdPASS) {
    Serial.println(F("[Web] Task creation failed"));
  }
  if (mqttStatusQueue && mqttEventQueue) {
    if (xTaskCreatePinnedToCore(mqttTask, "mqtt", 8192, nullptr, 1, nullptr, 0) != pdPASS) {
      Serial.println(F("[MQTT] Task creation failed"));
    }
  }
  Serial.println(F("Warming up ~30 s, then the detector arms."));
}

void loop() {
  delay(1000);
}
