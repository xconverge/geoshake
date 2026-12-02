// GeoShake DIY — a real earthquake trigger on a breadboard
// Copyright (C) 2024-2026 Appflows Teknoloji A.S.
// SPDX-License-Identifier: GPL-3.0-or-later
//
// Hardware:  ESP32-S3 + one or two LSM6DS3 / LSM6DSO accelerometers on SPI.
// Detection: the same STA/LTA algorithm the shipping GeoShake T1 runs, ported
//            from the published reference implementation and verified against
//            its golden vectors at boot — on this actual silicon, not just on
//            a PC.
//
// What this build does:      detects shaking, reports STA/LTA ratio and PGA,
//                            measures your noise floor, dumps the waveform
//                            around each trigger as CSV.
// What this build does NOT:  no calibrated noise floor, no network validation,
//                            no confirmed events, no signed OTA, no alert to
//                            anyone but you. It teaches you the physics. A T1
//                            puts a verified station on a global network.
//
// Wiring (run spi_probe first if you are unsure):
//   sensor VDD -> 3V3        SCLK -> GPIO 12
//   sensor GND -> GND        MOSI -> GPIO 11  (sensor pin marked SDA/SDI)
//   CS sensor 1 -> GPIO 9    MISO -> GPIO 13  (sensor pin marked SDO)
//   CS sensor 2 -> GPIO 10
//
// Serial monitor: 115200 baud.
// Flash with USB CDC On Boot: Enabled, or the serial output never appears.

#include <SPI.h>
#include "stalta.h"
#include "golden.h"
#include "lsm6_spi.h"
#include <WiFi.h>
#include <MQTT.h>
#include <ArduinoJson.h>
#include "secrets.h"

using namespace geoshake;

// ---- wiring -----------------------------------------------------------------
#define PIN_SCLK 12
#define PIN_MOSI 11
#define PIN_MISO 13
static const int CS_PINS[] = {9, 10};   // one per sensor; drop to {9} for a single sensor
static const int SENSOR_COUNT = sizeof(CS_PINS) / sizeof(CS_PINS[0]);

// ---- waveform ring buffer ---------------------------------------------------
// The T1 keeps ~6.5 s around each trigger. We keep ~2 s: enough to show the
// onset arriving *before* the trigger fired, which is the whole point of early
// warning — the P-wave is already in the buffer when the alarm goes off.
static const int RING_LEN = 220;              // ~2 s at ~109 Hz
static const int POST_TRIGGER_SAMPLES = 110;  // ~1 s recorded after the trigger

struct RingSample { double ax, ay, az, ratio; };
static RingSample ring[RING_LEN];
static int  ringHead = 0;
static bool ringFilled = false;

static StaltaState detector;
static Lsm6Spi sensors;

static int  postTriggerCountdown = -1;
static uint32_t triggerCount = 0;
static uint32_t sampleCount = 0;
static uint32_t lastStatusMs = 0;
static uint32_t rateWindowStart = 0;
static uint32_t rateWindowSamples = 0;
static double   measuredRate = 0.0;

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

  WiFi.mode(WIFI_STA);
  WiFi.setHostname("geoshake");
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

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


static void ringPush(double ax, double ay, double az, double ratio) {
  ring[ringHead] = {ax, ay, az, ratio};
  ringHead = (ringHead + 1) % RING_LEN;
  if (ringHead == 0) ringFilled = true;
}

static void dumpWaveform() {
  Serial.println();
  Serial.println(F("--- WAVEFORM DUMP (CSV) ---"));
  Serial.println(F("i,ax,ay,az,ratio"));
  const int count = ringFilled ? RING_LEN : ringHead;
  const int start = ringFilled ? ringHead : 0;
  for (int i = 0; i < count; i++) {
    const RingSample &s = ring[(start + i) % RING_LEN];
    Serial.print(i);       Serial.print(',');
    Serial.print(s.ax, 4); Serial.print(',');
    Serial.print(s.ay, 4); Serial.print(',');
    Serial.print(s.az, 4); Serial.print(',');
    Serial.println(s.ratio, 3);
  }
  Serial.println(F("--- END DUMP ---"));
  Serial.println();
}

void setup() {
  Serial.begin(115200);
  delay(400);

  Serial.println();
  Serial.println(F("GeoShake DIY seismometer"));
  Serial.println(F("========================"));

  // 1. Prove the DSP before trusting a single thing it says.
  Serial.print(F("Golden vector self-test ... "));
  const int golden = goldenSelfTest();
  if (golden != 0) {
    Serial.print(F("FAILED (case ")); Serial.print(golden); Serial.println(F(")"));
    Serial.println(F("The detection maths does not match the GeoShake reference."));
    Serial.println(F("Almost always: float instead of double, or -ffast-math enabled."));
    while (true) delay(1000);
  }
  Serial.println(F("PASS"));
  Serial.println(F("  -> bit-compatible with the reference DSP, on this chip"));

  // 2. Bring up the sensors.
  Serial.print(F("Sensors ... "));
  const int found = sensors.begin(PIN_SCLK, PIN_MISO, PIN_MOSI, CS_PINS, SENSOR_COUNT);
  if (found == 0) {
    Serial.println(F("NONE FOUND"));
    Serial.println(F("Run the spi_probe sketch — it sweeps MISO and reports the real wiring."));
    while (true) delay(1000);
  }
  Serial.print(found); Serial.print(F(" of ")); Serial.println(SENSOR_COUNT);
  for (int i = 0; i < SENSOR_COUNT; i++) {
    Serial.print(F("  CS=GPIO")); Serial.print(CS_PINS[i]);
    Serial.print(F("  WHO_AM_I=0x")); Serial.print(sensors.whoami(i), HEX);
    Serial.print(F("  ")); Serial.println(sensors.partName(i));
  }
  Serial.println(F("  104 Hz, +-2 g"));
  if (found >= 2) {
    Serial.println(F("  two sensors -> averaged: uncorrelated noise drops ~sqrt(2),"));
    Serial.println(F("  real ground motion does not. That is array gain, and it is"));
    Serial.println(F("  why the T1 carries four."));
  }

  detector = initStalta();
  rateWindowStart = millis();

  Serial.println();
  Serial.print(F("Warming up ~"));
  Serial.print(STALTA_PARAMS.warmupSamples / 109);
  Serial.println(F(" s — the long-term average has to fill before triggers arm."));
  Serial.println(F("Keep the desk still. Then knock on it."));
  Serial.println();

  // Initialize MQTT queues.
  mqttStatusQueue = xQueueCreate(
    1, sizeof(MqttSample));

  mqttEventQueue = xQueueCreate(
    8, sizeof(MqttSample));

  if (mqttStatusQueue && mqttEventQueue) {

    BaseType_t started = xTaskCreatePinnedToCore(
      mqttTask,
      "mqttTask",
      8192,
      nullptr,
      1,
      nullptr,
      0
    );

    if (started == pdPASS) {
      Serial.println(F("[MQTT] Networking task started"));
    } else {
      Serial.println(F("[MQTT] Failed to start task"));
    }

  } else {
    Serial.println(F("[MQTT] Queue allocation failed"));
  }
}

void loop() {
  if (!sensors.sampleReady()) return;

  double s[2][3];
  bool ok0 = sensors.read(0, s[0]);
  bool ok1 = (SENSOR_COUNT > 1) ? sensors.read(1, s[1]) : false;

  // Diagnostic only: assumes both sensors are flat
// and oriented in the same direction.
if (ok0 && ok1) {
  if (fabs(s[0][2] - s[1][2]) > 1.0) {
    Serial.printf(
      "[SENSOR MISMATCH] Z0=%.4f Z1=%.4f diff=%.4f\n",
      s[0][2],
      s[1][2],
      fabs(s[0][2] - s[1][2])
    );
  }
}

  if (!ok0 && !ok1) return;
  if (!ok0) { s[0][0] = s[1][0]; s[0][1] = s[1][1]; s[0][2] = s[1][2]; }

  double sample12[12];
  if (ok0 && ok1) {
    expandTwoSensors(s[0], s[1], sample12);      // (s0 + s1) / 2 — real array gain
  } else {
    expandSingleSensor(s[0][0], s[0][1], s[0][2], sample12);
  }

  const StaltaResult r = staltaStep(detector, sample12);

  sampleCount++;
  rateWindowSamples++;
  // Averaged reading, for the log and the waveform dump.
  const double ax = (sample12[0] + sample12[3] + sample12[6] + sample12[9]) / 4.0;
  const double ay = (sample12[1] + sample12[4] + sample12[7] + sample12[10]) / 4.0;
  const double az = (sample12[2] + sample12[5] + sample12[8] + sample12[11]) / 4.0;
  ringPush(ax, ay, az, r.ratio);

  if (r.fired) {
    triggerCount++;

    // Save the most recent reported PGA.
    lastPga = r.pga;

    // Queue the shaking event for immediate MQTT publishing.
    const MqttSample event = {
      ax,
      ay,
      az,
      r.ratio,
      sqrt(detector.lta),
      measuredRate,
      lastPga,
      triggerCount,
      millis() / 1000,
      detector.count >= STALTA_PARAMS.warmupSamples
    };

    if (mqttEventQueue) {
      if (xQueueSend(mqttEventQueue, &event, 0) != pdTRUE) {
        Serial.println(F("[MQTT] Event queue full"));
      }
    }

    Serial.println();

    Serial.println(F("*** SHAKING DETECTED ***"));
    Serial.print(F("  trigger #")); Serial.println(triggerCount);
    Serial.print(F("  STA/LTA  ")); Serial.print(r.ratio, 2);
    Serial.print(F("  (threshold ")); Serial.print(STALTA_PARAMS.trigger, 1); Serial.println(F(")"));
    Serial.print(F("  PGA      ")); Serial.print(r.pga, 4); Serial.println(F(" m/s^2"));
    postTriggerCountdown = POST_TRIGGER_SAMPLES;
  }

  if (postTriggerCountdown > 0) {
    postTriggerCountdown--;
  } else if (postTriggerCountdown == 0) {
    postTriggerCountdown = -1;
    dumpWaveform();
  }

  const uint32_t now = millis();

  // Measure the true sample rate over 5 s windows. The STA/LTA windows assume
  // ~109 Hz; if yours is far off, that is what to recompute the constants from.
  if (now - rateWindowStart >= 5000) {
    measuredRate = rateWindowSamples * 1000.0 / (now - rateWindowStart);
    rateWindowStart = now;
    rateWindowSamples = 0;
  }

  if (now - lastStatusMs >= 1000) {
    lastStatusMs = now;
    const bool warm = detector.count >= STALTA_PARAMS.warmupSamples;
    Serial.print(warm ? F("[armed] ") : F("[warmup] "));
    Serial.print(F("n="));      Serial.print(sampleCount);
    Serial.print(F("  rate=")); Serial.print(measuredRate, 1); Serial.print(F(" Hz"));
    Serial.print(F("  ratio=")); Serial.print(detector.sta / detector.lta, 2);
    // sqrt(LTA) is the RMS of the background — your noise floor, in m/s^2.
    Serial.print(F("  noise=")); Serial.print(sqrt(detector.lta), 5);
    Serial.print(F("  triggers=")); Serial.println(triggerCount);

    // Send the latest telemetry to the networking task.
    const MqttSample status = {
      ax,
      ay,
      az,
      r.ratio,
      sqrt(detector.lta),
      measuredRate,
      lastPga,
      triggerCount,
      now / 1000,
      warm
    };

    if (mqttStatusQueue) {
      xQueueOverwrite(mqttStatusQueue, &status);
    }
  }
}
