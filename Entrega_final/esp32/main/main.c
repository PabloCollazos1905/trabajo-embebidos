/**
 * @file main.c
 * @brief Control modular de tostadora de café sobre ESP-IDF y FreeRTOS
 *        con telemetría MQTT y respaldo Store-and-Forward en CSV (MicroSD).
 */

#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "mdns.h"

#include "freertos/FreeRTOS.h"
#include "freertos/event_groups.h"
#include "freertos/queue.h"
#include "freertos/task.h"
#include "driver/gpio.h"
#include "driver/i2c_master.h"
#include "driver/spi_master.h"
#include "driver/sdspi_host.h"
#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_rom_sys.h"
#include "esp_vfs_fat.h"
#include "esp_wifi.h"
#include "mqtt_client.h"
#include "nvs_flash.h"
#include "sdmmc_cmd.h"

static const char *TAG = "COFFEE_ROASTER";


#define WIFI_SSID               "......."
#define WIFI_PASS               "........."
#define RPI_MDNS_HOSTNAME "tostadora-mora"
#define MQTT_BROKER_PORT        1883
#define MQTT_TOPIC_TELEMETRY    "sensores/esp32/max6675"
#define MQTT_PUBLISH_PERIOD_MS  1000
#define MQTT_QUEUE_LENGTH       16
#define MQTT_JSON_BUFFER_SIZE   256
#define MDNS_QUERY_TIMEOUT_MS   3000
#define MDNS_RETRY_PERIOD_MS    5000
#define NET_WIFI_CONNECTED_BIT  BIT0
#define NET_MQTT_CONNECTED_BIT  BIT1
#define MQTT_PUB_ACK_TIMEOUT_MS 2000

#define NET_WIFI_CONNECTED_BIT   BIT0
#define NET_MQTT_CONNECTED_BIT   BIT1
#define NET_MQTT_PUB_ACK_BIT     BIT2
#define NET_MQTT_RECONNECTED_BIT BIT3
/** @} */

/** @name Pines y parámetros de hardware
 *  @{
 */
#define I2C_SDA_PIN GPIO_NUM_21
#define I2C_SCL_PIN GPIO_NUM_22
#define DS3231_I2C_ADDR 0x68
#define I2C_TIMEOUT_MS 50

/* Bus SPI2: dedicado exclusivamente a la MicroSD */
#define SPI_MISO_PIN GPIO_NUM_19
#define SPI_CLK_PIN  GPIO_NUM_18
#define SPI_MOSI_PIN GPIO_NUM_23
#define SD_CS_PIN    GPIO_NUM_5
#define SD_SPI_MAX_FREQ_KHZ 2000

/* Bus SPI3: dedicado exclusivamente al MAX6675 */
#define MAX6675_CLK_PIN  GPIO_NUM_12
#define MAX6675_MISO_PIN GPIO_NUM_36
#define MAX6675_CS_PIN   GPIO_NUM_4

#define SD_MOUNT_POINT   "/sdcard"
#define SD_LOG_PATH      "/sdcard/tueste.csv"
#define SD_PENDING_PATH  "/sdcard/pendiente.csv"
#define SD_SYNC_POS_PATH "/sdcard/sync.pos"
#define SD_CSV_HEADER \
    "Fecha,Hora,RTC_OK,Temperatura_C,Temp_OK,Objetivo_C,Calefactor,Ventilador,Motor,Estado,Emergencia,Perfil,Restante_s\n"
#define SD_SYNC_STEP_MS          80
#define SD_SYNC_RETRY_BACKOFF_MS 3000

#define LCD_RS_PIN GPIO_NUM_25
#define LCD_E_PIN  GPIO_NUM_26
#define LCD_D4_PIN GPIO_NUM_27
#define LCD_D5_PIN GPIO_NUM_14
#define LCD_D6_PIN GPIO_NUM_16
#define LCD_D7_PIN GPIO_NUM_13

#define BUTTON_PROFILE_1_PIN GPIO_NUM_34
#define BUTTON_PROFILE_2_PIN GPIO_NUM_35
#define BUTTON_PROFILE_3_PIN GPIO_NUM_32

#define HEATER_RELAY_PIN   GPIO_NUM_33
#define AGITATOR_MOTOR_PIN GPIO_NUM_2
#define COOLING_FAN_PIN    GPIO_NUM_15
#define BUZZER_PIN         GPIO_NUM_17

#define RELAY_ON  0
#define RELAY_OFF 1
#define TEMP_HYSTERESIS_C 2.0f
static const float PROFILE_TARGETS_C[3] = {100.0f, 120.0f, 140.0f};
#define MAX_SAFE_TEMP_C   155.0f
#define ROAST_DURATION_SEC 120
/** @} */

/** @name Temporización y tamaños de cola
 *  @{
 */
#define BUTTON_PERIOD_MS          50
#define TEMP_SENSOR_PERIOD_MS     500
#define RTC_PERIOD_MS             1000
#define CONTROL_FSM_PERIOD_MS     100
#define DISPLAY_REFRESH_PERIOD_MS 250
#define SD_LOG_PERIOD_MS          1000
#define EMERGENCY_HOLD_MS         1000
#define TEMP_STALE_TIMEOUT_MS     1500
#define BUTTON_QUEUE_LENGTH       8
#define SENSOR_QUEUE_LENGTH       1
#define ACTUATOR_QUEUE_LENGTH     8
#define DISPLAY_QUEUE_LENGTH      1
#define SD_QUEUE_LENGTH           20
/** @} */

/** @name Tipos de datos e IPC
 *  @{
 */
typedef enum {
    FSM_STATE_IDLE = 0,
    FSM_STATE_ROAST_ACTIVE,
    FSM_STATE_EMERGENCY
} ControlState_t;

typedef enum {
    BUTTON_EVENT_SHORT_PRESS = 0,
    BUTTON_EVENT_EMERGENCY_STOP
} ButtonEventType_t;

typedef enum {
    BUZZER_REQUEST_KEEP = 0,
    BUZZER_REQUEST_STOP,
    BUZZER_REQUEST_PATTERN,
    BUZZER_REQUEST_EMERGENCY
} BuzzerRequest_t;

typedef struct {
    char time_str[16];
    char date_str[16];
    float temperature_c;
    esp_err_t temp_status;
    esp_err_t rtc_status;
    bool heater_on;
    bool fan_on;
    bool motor_on;
    bool emergency_active;
    ControlState_t state;
    int32_t selected_profile;
    float target_temperature_c;
    int32_t remaining_seconds;
} Telemetry_t;

typedef struct {
    ButtonEventType_t type;
    uint8_t profile;
} ButtonEvent_t;

typedef struct {
    esp_err_t status;
    float temperature_c;
} TemperatureMessage_t;

typedef struct {
    esp_err_t status;
    char time_str[16];
    char date_str[16];
} TimeMessage_t;

typedef struct {
    bool heater_on;
    bool motor_on;
    bool fan_on;
    BuzzerRequest_t buzzer_request;
    uint32_t beep_duration_ms;
    uint8_t beep_count;
} ActuatorCommand_t;

static QueueHandle_t xButtonQueue;
static QueueHandle_t xTempQueue;
static QueueHandle_t xTimeQueue;
static QueueHandle_t xActuatorQueue;
static QueueHandle_t xDisplayQueue;
static QueueHandle_t xSDQueue;
static EventGroupHandle_t xNetEventGroup;

static i2c_master_bus_handle_t rtc_bus_handle;
static i2c_master_dev_handle_t rtc_device_handle;
static spi_device_handle_t max6675_device_handle;
static esp_mqtt_client_handle_t mqtt_client_handle;
static char current_broker_uri[64] = "";
static volatile int mqtt_last_acked_msg_id = -1;

/* Estado exclusivo de vTaskSDLogger (único dueño de FatFS) */
static bool sd_card_mounted;
static bool sd_has_pending;
static bool sd_sync_in_progress;
static bool sd_sync_backoff_active;
static TickType_t sd_sync_retry_after_tick;
static long sd_sync_offset;
static uint32_t sd_sync_unsaved_count;
static uint32_t sd_pending_rows_count;
static uint32_t sd_synced_rows_count;
/** @} */

static void vTaskButtons(void *pvParameters);
static void vTaskTempSensor(void *pvParameters);
static void vTaskRTCClock(void *pvParameters);
static void vTaskControlFSM(void *pvParameters);
static void vTaskActuators(void *pvParameters);
static void vTaskLCDDisplay(void *pvParameters);
static void vTaskSDLogger(void *pvParameters);

/** @name Conectividad Wi-Fi y MQTT
 *  @{
 */
static void mqtt_event_handler(void *handler_args,
                               esp_event_base_t base,
                               int32_t event_id,
                               void *event_data)
{
    (void)handler_args;
    (void)base;
    esp_mqtt_event_handle_t event = (esp_mqtt_event_handle_t)event_data;

    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED:
    xEventGroupSetBits(xNetEventGroup, NET_MQTT_CONNECTED_BIT);
    ESP_LOGI("MQTT", "Conectado al broker Mosquitto (%s).",
             current_broker_uri);
    break;

        case MQTT_EVENT_DISCONNECTED:
            mqtt_last_acked_msg_id = -1;
            xEventGroupClearBits(xNetEventGroup,
                                 NET_MQTT_CONNECTED_BIT |
                                 NET_MQTT_PUB_ACK_BIT |
                                 NET_MQTT_RECONNECTED_BIT);
            ESP_LOGW("MQTT",
                     "Desconectado del broker Mosquitto (Raspberry Pi). Los datos seguirán guardándose en la MicroSD.");
            break;

        case MQTT_EVENT_PUBLISHED:
            if (event != NULL) {
                mqtt_last_acked_msg_id = event->msg_id;
            }
            xEventGroupSetBits(xNetEventGroup, NET_MQTT_PUB_ACK_BIT);
            break;

        case MQTT_EVENT_ERROR:
            ESP_LOGE("MQTT", "Error MQTT (tipo %d).",
                     (event != NULL && event->error_handle != NULL)
                         ? (int)event->error_handle->error_type
                         : -1);
            break;

        default:
            break;
    }
}

/**
 * @brief Resuelve el nombre mDNS de la Raspberry Pi (mora.local) a una URI MQTT.
 * @return true si obtuvo una IPv4 válida, false si la Pi aún no responde.
 */
static bool resolver_broker_mdns(char *uri_out, size_t uri_len)
{
    esp_ip4_addr_t addr = {0};
    esp_err_t err = mdns_query_a(RPI_MDNS_HOSTNAME, MDNS_QUERY_TIMEOUT_MS, &addr);
    if (err != ESP_OK) {
        ESP_LOGW("MDNS", "No se encontró %s.local (%s); reintentando en %d s...",
                 RPI_MDNS_HOSTNAME, esp_err_to_name(err),
                 MDNS_RETRY_PERIOD_MS / 1000);
        return false;
    }

    int written = snprintf(uri_out, uri_len, "mqtt://" IPSTR ":%d",
                           IP2STR(&addr), MQTT_BROKER_PORT);
    if (written <= 0 || written >= (int)uri_len) {
        return false;
    }

    ESP_LOGI("MDNS", "Raspberry Pi encontrada en %s", uri_out);
    return true;
}

/**
 * @brief Tarea en segundo plano que descubre la Raspberry Pi por mDNS,
 *        reintenta si tarda en encender y actualiza la URI si cambia de IP.
 */
static void vTaskMqttDiscovery(void *pvParameters)
{
    (void)pvParameters;
    char discovered_uri[sizeof(current_broker_uri)];

    for (;;) {
        /* Espera sin consumir CPU hasta tener IP Wi-Fi */
        xEventGroupWaitBits(xNetEventGroup,
                            NET_WIFI_CONNECTED_BIT,
                            pdFALSE,
                            pdTRUE,
                            portMAX_DELAY);

        /* Si ya está conectado a Mosquitto, solo vigila periódicamente */
        if ((xEventGroupGetBits(xNetEventGroup) & NET_MQTT_CONNECTED_BIT) != 0U) {
            vTaskDelay(pdMS_TO_TICKS(MDNS_RETRY_PERIOD_MS));
            continue;
        }

        /* Consulta mora.local; si la Pi aún está encendiendo, reintenta */
        if (!resolver_broker_mdns(discovered_uri, sizeof(discovered_uri))) {
            vTaskDelay(pdMS_TO_TICKS(MDNS_RETRY_PERIOD_MS));
            continue;
        }

        if (mqtt_client_handle == NULL) {
            snprintf(current_broker_uri, sizeof(current_broker_uri),
                     "%s", discovered_uri);

            const esp_mqtt_client_config_t mqtt_cfg = {
                .broker.address.uri = current_broker_uri,
                .network.reconnect_timeout_ms = 5000,
                .session.keepalive = 30
                /* Si activas autenticación en Mosquitto:
                 * .credentials.username = "usuario",
                 * .credentials.authentication.password = "clave",
                 */
            };

            mqtt_client_handle = esp_mqtt_client_init(&mqtt_cfg);
            if (mqtt_client_handle == NULL) {
                ESP_LOGE("MQTT", "Sin memoria para crear cliente MQTT.");
                vTaskDelay(pdMS_TO_TICKS(MDNS_RETRY_PERIOD_MS));
                continue;
            }

            esp_err_t err = esp_mqtt_client_register_event(
                mqtt_client_handle, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
            if (err != ESP_OK) {
                ESP_LOGE("MQTT", "Error registrando eventos MQTT: %s",
                         esp_err_to_name(err));
                (void)esp_mqtt_client_destroy(mqtt_client_handle);
                mqtt_client_handle = NULL;
                vTaskDelay(pdMS_TO_TICKS(MDNS_RETRY_PERIOD_MS));
                continue;
            }

            err = esp_mqtt_client_start(mqtt_client_handle);
            if (err != ESP_OK) {
                ESP_LOGE("MQTT", "Error iniciando cliente MQTT: %s",
                         esp_err_to_name(err));
                (void)esp_mqtt_client_destroy(mqtt_client_handle);
                mqtt_client_handle = NULL;
            }
        } else if (strcmp(current_broker_uri, discovered_uri) != 0) {
            /* La Pi recibió otra IP: cambia el destino sin reiniciar la ESP32 */
            ESP_LOGI("MQTT", "Cambio de IP detectado (%s -> %s); reconectando...",
                     current_broker_uri, discovered_uri);
            (void)esp_mqtt_client_stop(mqtt_client_handle);
            snprintf(current_broker_uri, sizeof(current_broker_uri),
                     "%s", discovered_uri);
            (void)esp_mqtt_client_set_uri(mqtt_client_handle, current_broker_uri);
            (void)esp_mqtt_client_start(mqtt_client_handle);
        }

        vTaskDelay(pdMS_TO_TICKS(MDNS_RETRY_PERIOD_MS));
    }
}

/**
 * @brief Manejador de eventos Wi-Fi e IP con reconexión automática.
 */
static void wifi_event_handler(void *arg,
                               esp_event_base_t event_base,
                               int32_t event_id,
                               void *event_data)
{
    (void)arg;

    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        (void)esp_wifi_connect();
    } else if (event_base == WIFI_EVENT &&
               event_id == WIFI_EVENT_STA_DISCONNECTED) {
        xEventGroupClearBits(xNetEventGroup,
                             NET_WIFI_CONNECTED_BIT | NET_MQTT_CONNECTED_BIT);
        ESP_LOGW("WIFI", "Sin conexión Wi-Fi; reintentando...");
        (void)esp_wifi_connect();
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        const ip_event_got_ip_t *event = (const ip_event_got_ip_t *)event_data;
        ESP_LOGI("WIFI", "IP asignada: " IPSTR, IP2STR(&event->ip_info.ip));
        xEventGroupSetBits(xNetEventGroup, NET_WIFI_CONNECTED_BIT);
    }
}

/**
 * @brief Inicializa NVS, Wi-Fi STA, mDNS y la tarea de descubrimiento MQTT.
 * @return ESP_OK si el subsistema de red quedó configurado.
 */
static esp_err_t init_wifi_and_mqtt(void)
{
    esp_err_t result = nvs_flash_init();
    if (result == ESP_ERR_NVS_NO_FREE_PAGES ||
        result == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        result = nvs_flash_erase();
        if (result != ESP_OK) {
            return result;
        }
        result = nvs_flash_init();
    }
    if (result != ESP_OK) {
        return result;
    }

    result = esp_netif_init();
    if (result != ESP_OK) {
        return result;
    }
    result = esp_event_loop_create_default();
    if (result != ESP_OK) {
        return result;
    }
    if (esp_netif_create_default_wifi_sta() == NULL) {
        return ESP_FAIL;
    }

    result = mdns_init();
    if (result != ESP_OK) {
        ESP_LOGE("MDNS", "No se pudo inicializar mDNS: %s",
                 esp_err_to_name(result));
        return result;
    }

    const wifi_init_config_t wifi_init_cfg = WIFI_INIT_CONFIG_DEFAULT();
    result = esp_wifi_init(&wifi_init_cfg);
    if (result != ESP_OK) {
        return result;
    }

    result = esp_event_handler_instance_register(
        WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL, NULL);
    if (result != ESP_OK) {
        return result;
    }
    result = esp_event_handler_instance_register(
        IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL, NULL);
    if (result != ESP_OK) {
        return result;
    }

    wifi_config_t wifi_config = {0};
    strncpy((char *)wifi_config.sta.ssid, WIFI_SSID,
            sizeof(wifi_config.sta.ssid) - 1U);
    strncpy((char *)wifi_config.sta.password, WIFI_PASS,
            sizeof(wifi_config.sta.password) - 1U);
    wifi_config.sta.threshold.authmode =
        (strlen(WIFI_PASS) > 0U) ? WIFI_AUTH_WPA2_PSK : WIFI_AUTH_OPEN;

    result = esp_wifi_set_mode(WIFI_MODE_STA);
    if (result != ESP_OK) {
        return result;
    }
    result = esp_wifi_set_config(WIFI_IF_STA, &wifi_config);
    if (result != ESP_OK) {
        return result;
    }

    result = esp_wifi_start();
    if (result != ESP_OK) {
        return result;
    }

    if (xTaskCreate(vTaskMqttDiscovery, "mqtt_discovery",
                    4096, NULL, 1, NULL) != pdPASS) {
        ESP_LOGE("MQTT", "No se pudo crear la tarea mqtt_discovery.");
        return ESP_ERR_NO_MEM;
    }

    ESP_LOGI("WIFI", "Estación Wi-Fi + mDNS iniciada (SSID: %s, broker: %s.local).",
             WIFI_SSID, RPI_MDNS_HOSTNAME);
    return ESP_OK;
}

/** @name Conversión y acceso RTC
 *  @{
 */
static uint8_t bcd_to_decimal(uint8_t value)
{
    return (uint8_t)(((value >> 4) * 10U) + (value & 0x0FU));
}

static uint8_t decimal_to_bcd(uint8_t value)
{
    return (uint8_t)(((value / 10U) << 4) | (value % 10U));
}

static uint8_t parse_month(const char *month_text)
{
    static const char *const months[] = {
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"
    };
    for (uint8_t index = 0; index < 12; index++) {
        if (strncmp(month_text, months[index], 3) == 0) {
            return (uint8_t)(index + 1U);
        }
    }
    return 1;
}

static esp_err_t ds3231_init_or_update(i2c_master_dev_handle_t device_handle,
                                       bool force_reset)
{
    if (device_handle == NULL) {
        return ESP_ERR_INVALID_STATE;
    }

    uint8_t status_register = 0x0F;
    uint8_t status_value = 0;
    esp_err_t result = i2c_master_transmit_receive(
        device_handle, &status_register, 1, &status_value, 1, I2C_TIMEOUT_MS);
    if (result != ESP_OK) {
        return result;
    }

    if (force_reset || ((status_value & 0x80U) != 0U)) {
        char month_text[4] = {0};
        int day = 1, year = 2000, hour = 0, minute = 0, second = 0;
        (void)sscanf(__DATE__, "%3s %d %d", month_text, &day, &year);
        (void)sscanf(__TIME__, "%d:%d:%d", &hour, &minute, &second);

        uint8_t write_buffer[8] = {
            0x00,
            decimal_to_bcd((uint8_t)second),
            decimal_to_bcd((uint8_t)minute),
            decimal_to_bcd((uint8_t)hour),
            1,
            decimal_to_bcd((uint8_t)day),
            decimal_to_bcd(parse_month(month_text)),
            decimal_to_bcd((uint8_t)(year % 100))
        };

        result = i2c_master_transmit(device_handle, write_buffer,
                                     sizeof(write_buffer), I2C_TIMEOUT_MS);
        if (result != ESP_OK) {
            return result;
        }

        const uint8_t clear_osf[] = {0x0F, 0x00};
        return i2c_master_transmit(device_handle, clear_osf,
                                   sizeof(clear_osf), I2C_TIMEOUT_MS);
    }
    return ESP_OK;
}

static esp_err_t ds3231_get_time(i2c_master_dev_handle_t device_handle,
                                 struct tm *time_info)
{
    if (device_handle == NULL || time_info == NULL) {
        return ESP_ERR_INVALID_ARG;
    }

    uint8_t register_address = 0;
    uint8_t data[7] = {0};
    esp_err_t result = i2c_master_transmit_receive(
        device_handle, &register_address, 1, data, sizeof(data), I2C_TIMEOUT_MS);
    if (result != ESP_OK) {
        return result;
    }

    time_info->tm_sec  = bcd_to_decimal(data[0] & 0x7F);
    time_info->tm_min  = bcd_to_decimal(data[1] & 0x7F);
    time_info->tm_hour = bcd_to_decimal(data[2] & 0x3F);
    time_info->tm_mday = bcd_to_decimal(data[4] & 0x3F);
    time_info->tm_mon  = (int)bcd_to_decimal(data[5] & 0x1F) - 1;
    time_info->tm_year = (int)bcd_to_decimal(data[6]) + 100;
    return ESP_OK;
}
/** @} */

/** @name LCD paralelo de 16x2
 *  @{
 */
static void lcd_pulse_enable(void)
{
    (void)gpio_set_level(LCD_E_PIN, 1);
    esp_rom_delay_us(50);
    (void)gpio_set_level(LCD_E_PIN, 0);
    esp_rom_delay_us(100);
}

static void lcd_write_nibble(uint8_t nibble)
{
    (void)gpio_set_level(LCD_D4_PIN, (nibble >> 0) & 1U);
    (void)gpio_set_level(LCD_D5_PIN, (nibble >> 1) & 1U);
    (void)gpio_set_level(LCD_D6_PIN, (nibble >> 2) & 1U);
    (void)gpio_set_level(LCD_D7_PIN, (nibble >> 3) & 1U);
    esp_rom_delay_us(10);
    lcd_pulse_enable();
}

static void lcd_send_byte(uint8_t value, bool is_data)
{
    (void)gpio_set_level(LCD_RS_PIN, is_data ? 1 : 0);
    esp_rom_delay_us(10);
    lcd_write_nibble(value >> 4);
    lcd_write_nibble(value & 0x0F);
}

static void lcd_send_command(uint8_t command)
{
    lcd_send_byte(command, false);
    if (command == 0x01 || command == 0x02) {
        vTaskDelay(pdMS_TO_TICKS(10));
    } else {
        esp_rom_delay_us(200);
    }
}

static void lcd_send_character(char character)
{
    lcd_send_byte((uint8_t)character, true);
    esp_rom_delay_us(100);
}

static esp_err_t lcd_init_parallel(void)
{
    const gpio_config_t config = {
        .pin_bit_mask = (1ULL << LCD_RS_PIN) | (1ULL << LCD_E_PIN) |
                        (1ULL << LCD_D4_PIN) | (1ULL << LCD_D5_PIN) |
                        (1ULL << LCD_D6_PIN) | (1ULL << LCD_D7_PIN),
        .mode = GPIO_MODE_OUTPUT,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    esp_err_t result = gpio_config(&config);
    if (result != ESP_OK) {
        return result;
    }

    vTaskDelay(pdMS_TO_TICKS(100));
    (void)gpio_set_level(LCD_RS_PIN, 0);
    (void)gpio_set_level(LCD_E_PIN, 0);
    lcd_write_nibble(0x03);
    vTaskDelay(pdMS_TO_TICKS(10));
    lcd_write_nibble(0x03);
    vTaskDelay(pdMS_TO_TICKS(5));
    lcd_write_nibble(0x03);
    esp_rom_delay_us(500);
    lcd_write_nibble(0x02);
    vTaskDelay(pdMS_TO_TICKS(5));

    lcd_send_command(0x28);
    lcd_send_command(0x08);
    lcd_send_command(0x01);
    lcd_send_command(0x06);
    lcd_send_command(0x0C);
    return ESP_OK;
}

static void lcd_set_cursor(uint8_t column, uint8_t row)
{
    const uint8_t row_offsets[] = {0x00, 0x40};
    if (row > 1) {
        row = 1;
    }
    lcd_send_command((uint8_t)(0x80 | (column + row_offsets[row])));
}

static void lcd_write_line(uint8_t row, const char *text)
{
    char line[17];
    memset(line, ' ', 16);
    line[16] = '\0';
    if (text != NULL) {
        size_t length = strlen(text);
        if (length > 16) {
            length = 16;
        }
        memcpy(line, text, length);
    }

    lcd_set_cursor(0, row);
    for (size_t index = 0; index < 16; index++) {
        lcd_send_character(line[index]);
    }
}
/** @} */

/** @name Inicialización de periféricos
 *  @{
 */
static esp_err_t init_gpio(void)
{
    const gpio_config_t buttons_with_pullup = {
        .pin_bit_mask = 1ULL << BUTTON_PROFILE_3_PIN,
        .mode = GPIO_MODE_INPUT,
        .pull_up_en = GPIO_PULLUP_ENABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    const gpio_config_t buttons_external_pullup = {
        .pin_bit_mask = (1ULL << BUTTON_PROFILE_1_PIN) |
                        (1ULL << BUTTON_PROFILE_2_PIN),
        .mode = GPIO_MODE_INPUT,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    const gpio_config_t relay_output = {
        .pin_bit_mask = 1ULL << HEATER_RELAY_PIN,
        .mode = GPIO_MODE_OUTPUT,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .pull_up_en = GPIO_PULLUP_ENABLE,
        .intr_type = GPIO_INTR_DISABLE
    };

    esp_err_t result = gpio_set_level(HEATER_RELAY_PIN, RELAY_OFF);
    if (result != ESP_OK) {
        return result;
    }
    result = gpio_config(&relay_output);
    if (result != ESP_OK) {
        return result;
    }
    result = gpio_set_level(HEATER_RELAY_PIN, RELAY_OFF);
    if (result != ESP_OK) {
        return result;
    }

    const gpio_config_t other_outputs = {
        .pin_bit_mask = (1ULL << AGITATOR_MOTOR_PIN) |
                        (1ULL << COOLING_FAN_PIN) |
                        (1ULL << BUZZER_PIN),
        .mode = GPIO_MODE_OUTPUT,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    result = gpio_config(&other_outputs);
    if (result != ESP_OK) {
        return result;
    }
    (void)gpio_set_level(AGITATOR_MOTOR_PIN, 0);
    (void)gpio_set_level(COOLING_FAN_PIN, 0);
    (void)gpio_set_level(BUZZER_PIN, 0);

    result = gpio_config(&buttons_with_pullup);
    if (result != ESP_OK) {
        return result;
    }
    return gpio_config(&buttons_external_pullup);
}

static esp_err_t init_i2c_bus(void)
{
    (void)gpio_reset_pin(I2C_SDA_PIN);
    (void)gpio_reset_pin(I2C_SCL_PIN);

    const i2c_master_bus_config_t bus_config = {
        .i2c_port = I2C_NUM_0,
        .sda_io_num = I2C_SDA_PIN,
        .scl_io_num = I2C_SCL_PIN,
        .clk_source = I2C_CLK_SRC_DEFAULT,
        .flags.enable_internal_pullup = true
    };
    esp_err_t result = i2c_new_master_bus(&bus_config, &rtc_bus_handle);
    if (result != ESP_OK) {
        return result;
    }

    const i2c_device_config_t rtc_config = {
        .dev_addr_length = I2C_ADDR_BIT_LEN_7,
        .device_address = DS3231_I2C_ADDR,
        .scl_speed_hz = 400000
    };
    return i2c_master_bus_add_device(rtc_bus_handle, &rtc_config,
                                     &rtc_device_handle);
}

static esp_err_t init_spi_bus(void)
{
    /* 1. Bus SPI2 exclusivo para la MicroSD */
    const spi_bus_config_t sd_bus_config = {
        .mosi_io_num = SPI_MOSI_PIN,
        .miso_io_num = SPI_MISO_PIN,
        .sclk_io_num = SPI_CLK_PIN,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .max_transfer_sz = 4000
    };
    esp_err_t result = spi_bus_initialize(SPI2_HOST, &sd_bus_config,
                                          SPI_DMA_CH_AUTO);
    if (result != ESP_OK) {
        return result;
    }

    /* 2. Bus SPI3 exclusivo para el MAX6675 (sin MOSI y sin DMA) */
    const spi_bus_config_t max_bus_config = {
        .mosi_io_num = -1,
        .miso_io_num = MAX6675_MISO_PIN,
        .sclk_io_num = MAX6675_CLK_PIN,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .max_transfer_sz = 16
    };
    result = spi_bus_initialize(SPI3_HOST, &max_bus_config, SPI_DMA_DISABLED);
    if (result != ESP_OK) {
        return result;
    }

    const spi_device_interface_config_t sensor_config = {
        .clock_speed_hz = 400000,
        .mode = 0,
        .spics_io_num = MAX6675_CS_PIN,
        .cs_ena_pretrans = 2,
        .cs_ena_posttrans = 2,
        .queue_size = 1
    };
    return spi_bus_add_device(SPI3_HOST, &sensor_config,
                              &max6675_device_handle);
}

static QueueHandle_t create_queue(UBaseType_t length,
                                  UBaseType_t item_size,
                                  const char *queue_name)
{
    QueueHandle_t queue = xQueueCreate(length, item_size);
    if (queue == NULL) {
        ESP_LOGE(TAG, "No se pudo crear la cola %s.", queue_name);
    }
    return queue;
}

static esp_err_t create_task(TaskFunction_t task_entry,
                             const char *name,
                             uint32_t stack_size,
                             UBaseType_t priority)
{
    if (xTaskCreate(task_entry, name, stack_size, NULL, priority, NULL) != pdPASS) {
        ESP_LOGE(TAG, "No se pudo crear la tarea %s.", name);
        return ESP_ERR_NO_MEM;
    }
    return ESP_OK;
}
/** @} */

/** @name Utilidades CSV, SD y sincronización Store-and-Forward
 *  @{
 */
static void sd_save_sync_offset(long offset)
{
    FILE *file = fopen(SD_SYNC_POS_PATH, "w");
    if (file != NULL) {
        (void)fprintf(file, "%ld\n", offset);
        (void)fclose(file);
    }
}

static void sd_load_pending_state(void)
{
    sd_has_pending = false;
    sd_sync_in_progress = false;
    sd_sync_backoff_active = false;
    sd_sync_offset = 0;
    sd_sync_unsaved_count = 0;
    sd_pending_rows_count = 0;
    sd_synced_rows_count = 0;

    FILE *pending = fopen(SD_PENDING_PATH, "r");
    if (pending == NULL) {
        (void)remove(SD_SYNC_POS_PATH);
        return;
    }

    if (fseek(pending, 0, SEEK_END) != 0) {
        (void)fclose(pending);
        return;
    }
    long file_size = ftell(pending);

    if (file_size <= 0) {
        (void)fclose(pending);
        (void)remove(SD_PENDING_PATH);
        (void)remove(SD_SYNC_POS_PATH);
        return;
    }

    FILE *pos_file = fopen(SD_SYNC_POS_PATH, "r");
    if (pos_file != NULL) {
        long saved_pos = 0;
        if (fscanf(pos_file, "%ld", &saved_pos) == 1 && saved_pos > 0) {
            sd_sync_offset = saved_pos;
        }
        (void)fclose(pos_file);
    }

    if (sd_sync_offset >= file_size) {
        (void)fclose(pending);
        (void)remove(SD_PENDING_PATH);
        (void)remove(SD_SYNC_POS_PATH);
        sd_sync_offset = 0;
        return;
    }

    uint32_t pending_rows = 0;
    if (fseek(pending, sd_sync_offset, SEEK_SET) == 0) {
        char line[192];
        while (fgets(line, sizeof(line), pending) != NULL) {
            if (line[0] != '\0' && line[0] != '\n' && line[0] != '\r' &&
                strncmp(line, "Fecha,", 6) != 0) {
                pending_rows++;
            }
        }
    }
    (void)fclose(pending);

    if (pending_rows == 0U) {
        (void)remove(SD_PENDING_PATH);
        (void)remove(SD_SYNC_POS_PATH);
        sd_sync_offset = 0;
        return;
    }

    sd_pending_rows_count = pending_rows;
    sd_has_pending = true;
    ESP_LOGI("SD_SYNC",
             "Detectado respaldo previo en %s (%lu filas pendientes, %ld bytes, offset %ld); se sincronizarán al conectar con la Raspberry Pi.",
             SD_PENDING_PATH, (unsigned long)sd_pending_rows_count,
             file_size, sd_sync_offset);
}

static esp_err_t init_sd_card(void)
{
    const esp_vfs_fat_sdmmc_mount_config_t mount_config = {
        .format_if_mount_failed = false,
        .max_files = 5,
        .allocation_unit_size = 16 * 1024
    };
    sdmmc_card_t *card = NULL;
    sdmmc_host_t host = SDSPI_HOST_DEFAULT();
    host.slot = SPI2_HOST;
    host.max_freq_khz = SD_SPI_MAX_FREQ_KHZ;

    sdspi_device_config_t slot_config = SDSPI_DEVICE_CONFIG_DEFAULT();
    slot_config.gpio_cs = SD_CS_PIN;
    slot_config.host_id = host.slot;

    esp_err_t result = esp_vfs_fat_sdspi_mount(
        SD_MOUNT_POINT, &host, &slot_config, &mount_config, &card);
    if (result != ESP_OK) {
        sd_card_mounted = false;
        ESP_LOGE("SD", "No se pudo montar la MicroSD: %s",
                 esp_err_to_name(result));
        return result;
    }

    FILE *file = fopen(SD_LOG_PATH, "a");
    if (file == NULL) {
        sd_card_mounted = false;
        ESP_LOGE("SD", "No se pudo abrir %s.", SD_LOG_PATH);
        return ESP_FAIL;
    }
    if (fseek(file, 0, SEEK_END) == 0 && ftell(file) == 0) {
        (void)fputs(SD_CSV_HEADER, file);
    }
    (void)fclose(file);

    sd_card_mounted = true;
    ESP_LOGI("SD", "MicroSD montada en %s a %d kHz. Registro continuo activo en %s.",
             SD_MOUNT_POINT, SD_SPI_MAX_FREQ_KHZ, SD_LOG_PATH);
    sd_load_pending_state();
    return ESP_OK;
}

static bool sd_append_csv_row(const char *path, const Telemetry_t *t)
{
    FILE *file = fopen(path, "a");
    if (file == NULL) {
        return false;
    }

    if (fseek(file, 0, SEEK_END) == 0 && ftell(file) == 0) {
        if (fputs(SD_CSV_HEADER, file) < 0) {
            (void)fclose(file);
            return false;
        }
    }

    int written = fprintf(
        file,
        "%s,%s,%d,%.2f,%d,%.2f,%d,%d,%d,%d,%d,%ld,%ld\n",
        t->date_str,
        t->time_str,
        (t->rtc_status == ESP_OK) ? 1 : 0,
        (double)t->temperature_c,
        (t->temp_status == ESP_OK) ? 1 : 0,
        (double)t->target_temperature_c,
        t->heater_on ? 1 : 0,
        t->fan_on ? 1 : 0,
        t->motor_on ? 1 : 0,
        (int)t->state,
        t->emergency_active ? 1 : 0,
        (long)t->selected_profile,
        (long)t->remaining_seconds);

    int close_result = fclose(file);
    return (written > 0 && close_result == 0);
}

static int format_telemetry_json(const Telemetry_t *t, char *buf, size_t size)
{
    int written = snprintf(
        buf, size,
        "{\"date\":\"%s\",\"time\":\"%s\",\"rtc_ok\":%d,"
        "\"temp_c\":%.2f,\"temp_ok\":%d,\"target_c\":%.2f,"
        "\"heater\":%d,\"fan\":%d,\"motor\":%d,"
        "\"state\":%d,\"emergency\":%d,\"profile\":%ld,\"remaining_s\":%ld}",
        t->date_str,
        t->time_str,
        (t->rtc_status == ESP_OK) ? 1 : 0,
        (double)t->temperature_c,
        (t->temp_status == ESP_OK) ? 1 : 0,
        (double)t->target_temperature_c,
        t->heater_on ? 1 : 0,
        t->fan_on ? 1 : 0,
        t->motor_on ? 1 : 0,
        (int)t->state,
        t->emergency_active ? 1 : 0,
        (long)t->selected_profile,
        (long)t->remaining_seconds);

    if (written <= 0 || written >= (int)size) {
        return -1;
    }
    return written;
}

/**
 * @brief Convierte una línea CSV de pendiente.csv a la trama JSON MQTT.
 * @return >0 bytes escritos, 0 si es cabecera/línea vacía, -1 si hay error.
 */
static int format_csv_row_to_json(const char *csv_line,
                                  char *buf,
                                  size_t size,
                                  char *out_date,
                                  size_t out_date_size,
                                  char *out_time,
                                  size_t out_time_size,
                                  float *out_temp_c)
{
    if (csv_line == NULL || csv_line[0] == '\0' ||
        csv_line[0] == '\n' || csv_line[0] == '\r') {
        return 0;
    }

    char date_str[16] = {0};
    char time_str[16] = {0};
    int rtc_ok = 0, temp_ok = 0, heater = 0, fan = 0, motor = 0;
    int state = 0, emergency = 0;
    float temp_c = 0.0f, target_c = 0.0f;
    long profile = 0, remaining_s = 0;

    int parsed = sscanf(
        csv_line,
        "%15[^,],%15[^,],%d,%f,%d,%f,%d,%d,%d,%d,%d,%ld,%ld",
        date_str, time_str, &rtc_ok, &temp_c, &temp_ok, &target_c,
        &heater, &fan, &motor, &state, &emergency, &profile, &remaining_s);

    if (parsed != 13) {
        return 0; /* Salta cabecera CSV o línea incompleta */
    }

    int written = snprintf(
        buf, size,
        "{\"date\":\"%s\",\"time\":\"%s\",\"rtc_ok\":%d,"
        "\"temp_c\":%.2f,\"temp_ok\":%d,\"target_c\":%.2f,"
        "\"heater\":%d,\"fan\":%d,\"motor\":%d,"
        "\"state\":%d,\"emergency\":%d,\"profile\":%ld,\"remaining_s\":%ld}",
        date_str, time_str, rtc_ok, (double)temp_c, temp_ok, (double)target_c,
        heater, fan, motor, state, emergency, profile, remaining_s);

    if (written <= 0 || written >= (int)size) {
        return -1;
    }

    if (out_date != NULL && out_date_size > 0U) {
        (void)snprintf(out_date, out_date_size, "%s", date_str);
    }
    if (out_time != NULL && out_time_size > 0U) {
        (void)snprintf(out_time, out_time_size, "%s", time_str);
    }
    if (out_temp_c != NULL) {
        *out_temp_c = temp_c;
    }
    return written;
}

/**
 * @brief Publica por MQTT con QoS 1 y espera el PUBACK exacto del msg_id publicado.
 */
static bool mqtt_publish_with_ack(const char *payload, int len)
{
    if (mqtt_client_handle == NULL ||
        (xEventGroupGetBits(xNetEventGroup) & NET_MQTT_CONNECTED_BIT) == 0U) {
        return false;
    }

    mqtt_last_acked_msg_id = -1;
    (void)xEventGroupClearBits(xNetEventGroup, NET_MQTT_PUB_ACK_BIT);
    int msg_id = esp_mqtt_client_publish(
        mqtt_client_handle, MQTT_TOPIC_TELEMETRY, payload, len, 1, 0);
    if (msg_id <= 0) {
        return false;
    }

    const TickType_t start_tick = xTaskGetTickCount();
    const TickType_t timeout_ticks = pdMS_TO_TICKS(MQTT_PUB_ACK_TIMEOUT_MS);

    for (;;) {
        if (mqtt_last_acked_msg_id == msg_id) {
            return true;
        }
        if ((xEventGroupGetBits(xNetEventGroup) & NET_MQTT_CONNECTED_BIT) == 0U) {
            return false;
        }

        TickType_t elapsed_ticks = xTaskGetTickCount() - start_tick;
        if (elapsed_ticks >= timeout_ticks) {
            return false;
        }

        (void)xEventGroupWaitBits(
            xNetEventGroup, NET_MQTT_PUB_ACK_BIT,
            pdTRUE, pdFALSE, timeout_ticks - elapsed_ticks);
    }
}

static void sd_sync_one_pending_row(char *payload, size_t payload_size)
{
    FILE *file = fopen(SD_PENDING_PATH, "r");
    if (file == NULL) {
        sd_has_pending = false;
        sd_sync_in_progress = false;
        sd_sync_backoff_active = false;
        sd_sync_offset = 0;
        sd_sync_unsaved_count = 0;
        sd_pending_rows_count = 0;
        sd_synced_rows_count = 0;
        (void)remove(SD_SYNC_POS_PATH);
        return;
    }

    if (fseek(file, sd_sync_offset, SEEK_SET) != 0) {
        (void)fclose(file);
        return;
    }

    char line[192];
    char row_date[16] = {0};
    char row_time[16] = {0};
    float row_temp_c = 0.0f;
    int json_len = 0;
    long next_offset = sd_sync_offset;
    bool found_row = false;

    while (fgets(line, sizeof(line), file) != NULL) {
        next_offset = ftell(file);
        json_len = format_csv_row_to_json(
            line, payload, payload_size,
            row_date, sizeof(row_date),
            row_time, sizeof(row_time),
            &row_temp_c);
        if (json_len > 0) {
            found_row = true;
            break;
        }
        if (json_len < 0) {
            ESP_LOGW("SD_SYNC",
                     "Fila CSV omitida por error de formato JSON (offset %ld).",
                     sd_sync_offset);
        }
        sd_sync_offset = next_offset;
    }
    (void)fclose(file);

    if (!found_row) {
        (void)remove(SD_PENDING_PATH);
        (void)remove(SD_SYNC_POS_PATH);
        uint32_t total_synced = sd_synced_rows_count;
        sd_has_pending = false;
        sd_sync_in_progress = false;
        sd_sync_backoff_active = false;
        sd_sync_offset = 0;
        sd_sync_unsaved_count = 0;
        sd_pending_rows_count = 0;
        sd_synced_rows_count = 0;
        ESP_LOGI("SD_SYNC",
                 ">>> Sincronización COMPLETADA (%lu registros atrasados subidos a la Raspberry Pi). Volviendo a tiempo real.",
                 (unsigned long)total_synced);
        return;
    }

    if (!sd_sync_in_progress) {
        sd_sync_in_progress = true;
        sd_synced_rows_count = 0;
        ESP_LOGI("SD_SYNC",
                 ">>> Conexión con Raspberry Pi restablecida. Iniciando sincronización de %lu registros pendientes desde %s...",
                 (unsigned long)sd_pending_rows_count, SD_PENDING_PATH);
    }

    if (mqtt_publish_with_ack(payload, json_len)) {
        sd_sync_offset = next_offset;
        sd_sync_unsaved_count++;
        sd_synced_rows_count++;
        if (sd_pending_rows_count > 0U) {
            sd_pending_rows_count--;
        }
        ESP_LOGI("SD_SYNC",
                 "[SINCRONIZANDO #%lu] Subido a RPi (ACK OK): %s %s | T=%.2f C | Restantes: %lu",
                 (unsigned long)sd_synced_rows_count,
                 row_date, row_time, (double)row_temp_c,
                 (unsigned long)sd_pending_rows_count);
        if (sd_sync_unsaved_count >= 5U) {
            sd_save_sync_offset(sd_sync_offset);
            sd_sync_unsaved_count = 0;
        }
    } else {
        /* Se cayó la conexión a mitad de sincronización; guardar progreso y pausar */
        if (sd_sync_unsaved_count > 0U) {
            sd_save_sync_offset(sd_sync_offset);
            sd_sync_unsaved_count = 0;
        }
        sd_sync_in_progress = false;
        sd_sync_backoff_active = true;
        sd_sync_retry_after_tick =
            xTaskGetTickCount() + pdMS_TO_TICKS(SD_SYNC_RETRY_BACKOFF_MS);
        ESP_LOGW("SD_SYNC",
                 "Sincronización pausada por falta de ACK de la Raspberry Pi (offset %ld, pendientes %lu). Se reanudará al reconectar.",
                 sd_sync_offset, (unsigned long)sd_pending_rows_count);
    }
}
/** @} */

/** @name Drivers de sensor y publicación de eventos
 *  @{
 */
static esp_err_t max6675_read_temperature(float *temperature_c)
{
    if (temperature_c == NULL || max6675_device_handle == NULL) {
        return ESP_ERR_INVALID_STATE;
    }

    spi_transaction_t transaction = {
        .flags = SPI_TRANS_USE_RXDATA,
        .length = 16,
        .rxlength = 16
    };
    esp_err_t result = spi_device_transmit(max6675_device_handle, &transaction);
    if (result != ESP_OK) {
        return result;
    }

    uint16_t raw_data =
        ((uint16_t)transaction.rx_data[0] << 8) | transaction.rx_data[1];
    ESP_LOGD("MAX6675", "RAW=0x%04X", raw_data);
    if ((raw_data & 0x04U) != 0U) {
        return ESP_ERR_INVALID_RESPONSE;
    }

    *temperature_c = (float)(raw_data >> 3) * 0.25f;
    return ESP_OK;
}

static uint8_t read_pressed_profile(void)
{
    if (gpio_get_level(BUTTON_PROFILE_1_PIN) == 0) return 1;
    if (gpio_get_level(BUTTON_PROFILE_2_PIN) == 0) return 2;
    if (gpio_get_level(BUTTON_PROFILE_3_PIN) == 0) return 3;
    return 0;
}

static bool is_profile_button_pressed(uint8_t profile)
{
    switch (profile) {
        case 1: return gpio_get_level(BUTTON_PROFILE_1_PIN) == 0;
        case 2: return gpio_get_level(BUTTON_PROFILE_2_PIN) == 0;
        case 3: return gpio_get_level(BUTTON_PROFILE_3_PIN) == 0;
        default: return false;
    }
}

static void wait_for_button_release(void)
{
    while (gpio_get_level(BUTTON_PROFILE_1_PIN) == 0 ||
           gpio_get_level(BUTTON_PROFILE_2_PIN) == 0 ||
           gpio_get_level(BUTTON_PROFILE_3_PIN) == 0) {
        vTaskDelay(pdMS_TO_TICKS(20));
    }
}

static void publish_button_event(const ButtonEvent_t *event)
{
    if (xQueueSend(xButtonQueue, event, 0) != pdPASS) {
        ESP_LOGW("BUTTON", "Cola de botones llena; evento descartado.");
    }
}
/** @} */

/** @name Tareas de adquisición de datos
 *  @{
 */
static void vTaskButtons(void *pvParameters)
{
    (void)pvParameters;
    TickType_t last_wake = xTaskGetTickCount();
    const TickType_t debounce_ticks = pdMS_TO_TICKS(BUTTON_PERIOD_MS);
    const TickType_t hold_ticks = pdMS_TO_TICKS(EMERGENCY_HOLD_MS);
    uint8_t tracked_profile = 0;
    TickType_t press_started = 0;
    bool press_debounced = false;
    bool emergency_sent = false;

    for (;;) {
        TickType_t now_tick = xTaskGetTickCount();
        uint8_t pressed_profile = read_pressed_profile();

        if (tracked_profile == 0 && pressed_profile != 0) {
            tracked_profile = pressed_profile;
            press_started = now_tick;
            press_debounced = false;
            emergency_sent = false;
        } else if (tracked_profile != 0) {
            if (!is_profile_button_pressed(tracked_profile)) {
                if (press_debounced && !emergency_sent) {
                    wait_for_button_release();
                    const ButtonEvent_t event = {
                        .type = BUTTON_EVENT_SHORT_PRESS,
                        .profile = tracked_profile
                    };
                    publish_button_event(&event);
                }
                tracked_profile = 0;
                press_debounced = false;
                emergency_sent = false;
            } else {
                TickType_t held_ticks = now_tick - press_started;
                if (!press_debounced && held_ticks >= debounce_ticks) {
                    press_debounced = true;
                }
                if (press_debounced && !emergency_sent &&
                    held_ticks >= hold_ticks) {
                    const ButtonEvent_t event = {
                        .type = BUTTON_EVENT_EMERGENCY_STOP,
                        .profile = tracked_profile
                    };
                    publish_button_event(&event);
                    emergency_sent = true;
                    wait_for_button_release();
                    tracked_profile = 0;
                    press_debounced = false;
                    emergency_sent = false;
                    last_wake = xTaskGetTickCount();
                }
            }
        }

        vTaskDelayUntil(&last_wake, debounce_ticks);
    }
}

static void vTaskTempSensor(void *pvParameters)
{
    (void)pvParameters;
    TickType_t last_wake = xTaskGetTickCount();
    esp_err_t previous_status = ESP_OK;

    for (;;) {
        TemperatureMessage_t message = {
            .status = ESP_FAIL,
            .temperature_c = 0.0f
        };
        message.status = max6675_read_temperature(&message.temperature_c);
        if (message.status != previous_status) {
            if (message.status == ESP_OK) {
                ESP_LOGI("MAX6675", "Lectura de termocupla recuperada.");
            } else {
                ESP_LOGW("MAX6675", "Lectura inválida: %s",
                         esp_err_to_name(message.status));
            }
            previous_status = message.status;
        }
        (void)xQueueOverwrite(xTempQueue, &message);
        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(TEMP_SENSOR_PERIOD_MS));
    }
}

static void vTaskRTCClock(void *pvParameters)
{
    (void)pvParameters;
    TickType_t last_wake = xTaskGetTickCount();
    esp_err_t init_status = ds3231_init_or_update(rtc_device_handle, false);
    if (init_status != ESP_OK) {
        ESP_LOGE("RTC", "No se pudo inicializar DS3231: %s",
                 esp_err_to_name(init_status));
    }

    esp_err_t previous_status = ESP_OK;
    for (;;) {
        TimeMessage_t message = {
            .status = ESP_FAIL,
            .time_str = "RTC ERR",
            .date_str = "--/--/----"
        };
        struct tm time_info = {0};
        message.status = ds3231_get_time(rtc_device_handle, &time_info);
        if (message.status == ESP_OK) {
            (void)strftime(message.time_str, sizeof(message.time_str),
                           "%H:%M:%S", &time_info);
            (void)strftime(message.date_str, sizeof(message.date_str),
                           "%d/%m/%Y", &time_info);
        }

        if (message.status != previous_status) {
            if (message.status == ESP_OK) {
                ESP_LOGI("RTC", "Lectura DS3231 recuperada.");
            } else {
                ESP_LOGW("RTC", "No se pudo leer DS3231: %s",
                         esp_err_to_name(message.status));
            }
            previous_status = message.status;
        }
        (void)xQueueOverwrite(xTimeQueue, &message);
        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(RTC_PERIOD_MS));
    }
}
/** @} */

/** @name FSM y comandos de actuadores
 *  @{
 */
static bool send_actuator_command(const ActuatorCommand_t *state,
                                  BuzzerRequest_t buzzer_request,
                                  uint32_t beep_duration_ms,
                                  uint8_t beep_count)
{
    ActuatorCommand_t command = *state;
    command.buzzer_request = buzzer_request;
    command.beep_duration_ms = beep_duration_ms;
    command.beep_count = beep_count;
    if (xQueueSend(xActuatorQueue, &command, pdMS_TO_TICKS(20)) != pdPASS) {
        ESP_LOGE("ACTUATOR", "No se pudo publicar el comando de salidas.");
        return false;
    }
    return true;
}
    
    static void enter_emergency(Telemetry_t *telemetry,
                            ActuatorCommand_t *actuators)
{
    telemetry->state = FSM_STATE_EMERGENCY;
    telemetry->emergency_active = true;
    telemetry->heater_on = false;
    telemetry->motor_on = false;
    telemetry->fan_on = true;
    telemetry->selected_profile = 0;
    telemetry->target_temperature_c = 0.0f;
    telemetry->remaining_seconds = 0;

    actuators->heater_on = false;
    actuators->motor_on = false;
    actuators->fan_on = true;
    (void)send_actuator_command(actuators, BUZZER_REQUEST_EMERGENCY, 0, 0);
}

static bool start_roast(uint8_t profile,
                        TickType_t now_tick,
                        TickType_t *roast_started_tick,
                        Telemetry_t *telemetry,
                        ActuatorCommand_t *actuators)
{
    if (profile < 1 || profile > 3 || telemetry->temp_status != ESP_OK) {
        ESP_LOGW("FSM", "Tueste no iniciado: perfil o temperatura inválidos.");
        return false;
    }

    telemetry->state = FSM_STATE_ROAST_ACTIVE;
    telemetry->emergency_active = false;
    telemetry->selected_profile = profile;
    telemetry->target_temperature_c = PROFILE_TARGETS_C[profile - 1U];
    telemetry->remaining_seconds = ROAST_DURATION_SEC;
    telemetry->heater_on = false;
    telemetry->motor_on = true;
    telemetry->fan_on = false;
    *roast_started_tick = now_tick;

    actuators->heater_on = false;
    actuators->motor_on = true;
    actuators->fan_on = false;
    (void)send_actuator_command(actuators, BUZZER_REQUEST_PATTERN, 100, 2);
    ESP_LOGI("FSM", "Perfil %u iniciado: objetivo %.1f C.",
             (unsigned)profile, (double)telemetry->target_temperature_c);
    return true;
}

static void vTaskControlFSM(void *pvParameters)
{
    (void)pvParameters;
    TickType_t last_wake = xTaskGetTickCount();
    TickType_t roast_started_tick = 0;
    TickType_t last_valid_temperature_tick = 0;
    TickType_t last_display_tick = 0;
    TickType_t last_sd_tick = xTaskGetTickCount() -
                              pdMS_TO_TICKS(SD_LOG_PERIOD_MS);
    TickType_t last_sd_drop_log_tick = 0;

    Telemetry_t telemetry = {
        .time_str = "RTC ERR",
        .date_str = "--/--/----",
        .temperature_c = 0.0f,
        .temp_status = ESP_ERR_INVALID_STATE,
        .rtc_status = ESP_ERR_INVALID_STATE,
        .heater_on = false,
        .fan_on = false,
        .motor_on = false,
        .emergency_active = false,
        .state = FSM_STATE_IDLE,
        .selected_profile = 0,
        .target_temperature_c = 0.0f,
        .remaining_seconds = 0
    };
    ActuatorCommand_t actuators = {
        .heater_on = false,
        .motor_on = false,
        .fan_on = false,
        .buzzer_request = BUZZER_REQUEST_KEEP,
        .beep_duration_ms = 0,
        .beep_count = 0
    };
    bool display_dirty = true;

    for (;;) {
        TemperatureMessage_t temperature_message;
        while (xQueueReceive(xTempQueue, &temperature_message, 0) == pdPASS) {
            telemetry.temp_status = temperature_message.status;
            if (temperature_message.status == ESP_OK) {
                telemetry.temperature_c = temperature_message.temperature_c;
                last_valid_temperature_tick = xTaskGetTickCount();
            }
            display_dirty = true;
        }

        TimeMessage_t time_message;
        while (xQueueReceive(xTimeQueue, &time_message, 0) == pdPASS) {
            telemetry.rtc_status = time_message.status;
            (void)snprintf(telemetry.time_str, sizeof(telemetry.time_str),
                           "%s", time_message.time_str);
            (void)snprintf(telemetry.date_str, sizeof(telemetry.date_str),
                           "%s", time_message.date_str);
            display_dirty = true;
        }

        ButtonEvent_t button_event;
        while (xQueueReceive(xButtonQueue, &button_event, 0) == pdPASS) {
            if (telemetry.state == FSM_STATE_ROAST_ACTIVE &&
                button_event.type == BUTTON_EVENT_EMERGENCY_STOP) {
                ESP_LOGW("SAFETY", "Parada de emergencia sostenida por el usuario.");
                enter_emergency(&telemetry, &actuators);
                display_dirty = true;
            } else if (telemetry.state == FSM_STATE_EMERGENCY &&
                       button_event.type == BUTTON_EVENT_SHORT_PRESS) {
                telemetry.state = FSM_STATE_IDLE;
                telemetry.emergency_active = false;
                telemetry.heater_on = false;
                telemetry.motor_on = false;
                telemetry.fan_on = false;
                telemetry.selected_profile = 0;
                actuators.heater_on = false;
                actuators.motor_on = false;
                actuators.fan_on = false;
                telemetry.selected_profile = 0;
                telemetry.target_temperature_c = 0.0f;
                telemetry.remaining_seconds = 0;
                (void)send_actuator_command(&actuators, BUZZER_REQUEST_STOP, 0, 0);
                ESP_LOGI("FSM", "Alerta de emergencia limpiada por el usuario.");
                display_dirty = true;
            } else if (telemetry.state == FSM_STATE_IDLE &&
                       !telemetry.emergency_active &&
                       button_event.type == BUTTON_EVENT_SHORT_PRESS) {
                display_dirty |= start_roast(button_event.profile,
                                             xTaskGetTickCount(),
                                             &roast_started_tick,
                                             &telemetry,
                                             &actuators);
            }
        }
        
        if (telemetry.state != FSM_STATE_EMERGENCY &&
         telemetry.temp_status == ESP_OK &&
         telemetry.temperature_c >= MAX_SAFE_TEMP_C) {
         ESP_LOGE("SAFETY",
                  "Sobretemperatura (%.2f C >= %.1f C); parada de emergencia.",
                  (double)telemetry.temperature_c, (double)MAX_SAFE_TEMP_C);
         enter_emergency(&telemetry, &actuators);
         display_dirty = true;
        }

        if (telemetry.state == FSM_STATE_ROAST_ACTIVE) {
            if (telemetry.temp_status != ESP_OK) {
                ESP_LOGE("SAFETY", "Falla de termocupla durante el tueste; parada segura.");
                enter_emergency(&telemetry, &actuators);
                display_dirty = true;
            } else if ((xTaskGetTickCount() - last_valid_temperature_tick) >=
                       pdMS_TO_TICKS(TEMP_STALE_TIMEOUT_MS)) {
                ESP_LOGE("SAFETY", "Muestra de temperatura obsoleta; parada de emergencia.");
                enter_emergency(&telemetry, &actuators);
                display_dirty = true;
            } else {
                TickType_t elapsed_ticks = xTaskGetTickCount() - roast_started_tick;
                uint32_t elapsed_seconds =
                    (uint32_t)(elapsed_ticks / configTICK_RATE_HZ);

                if (elapsed_seconds >= ROAST_DURATION_SEC) {
                    telemetry.state = FSM_STATE_IDLE;
                    telemetry.emergency_active = false;
                    telemetry.heater_on = false;
                    telemetry.motor_on = false;
                    telemetry.fan_on = true;
                    telemetry.selected_profile = 0;
                    telemetry.target_temperature_c = 0.0f;
                    telemetry.remaining_seconds = 0;
                    actuators.heater_on = false;
                    actuators.motor_on = false;
                    actuators.fan_on = true;
                    (void)send_actuator_command(&actuators,
                                                BUZZER_REQUEST_PATTERN,
                                                400, 3);
                    ESP_LOGI("FSM", "Tueste finalizado normalmente.");
                    display_dirty = true;
                } else {
                    telemetry.remaining_seconds =
                        ROAST_DURATION_SEC - (int32_t)elapsed_seconds;
                    bool desired_heater_on = telemetry.heater_on;
                    if (telemetry.temperature_c <
                        (telemetry.target_temperature_c - TEMP_HYSTERESIS_C)) {
                        desired_heater_on = true;
                    } else if (telemetry.temperature_c >
                               (telemetry.target_temperature_c + TEMP_HYSTERESIS_C)) {
                        desired_heater_on = false;
                    }

                    if (desired_heater_on != telemetry.heater_on) {
                        telemetry.heater_on = desired_heater_on;
                        actuators.heater_on = desired_heater_on;
                        (void)send_actuator_command(&actuators,
                                                    BUZZER_REQUEST_KEEP, 0, 0);
                    }
                }
            }
        }

        TickType_t now_tick = xTaskGetTickCount();
        if (display_dirty ||
            (now_tick - last_display_tick) >=
                pdMS_TO_TICKS(DISPLAY_REFRESH_PERIOD_MS)) {
            (void)xQueueOverwrite(xDisplayQueue, &telemetry);
            last_display_tick = now_tick;
            display_dirty = false;
        }

        if ((now_tick - last_sd_tick) >= pdMS_TO_TICKS(SD_LOG_PERIOD_MS)) {
            if (xQueueSend(xSDQueue, &telemetry, 0) != pdPASS &&
                (now_tick - last_sd_drop_log_tick) >= pdMS_TO_TICKS(10000)) {
                ESP_LOGW("FSM", "Cola SD/MQTT llena; muestra descartada.");
                last_sd_drop_log_tick = now_tick;
            }
            last_sd_tick = now_tick;
        }

        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(CONTROL_FSM_PERIOD_MS));
    }
}
/** @} */

/** @name Tareas de salida, registro CSV y sincronización MQTT
 *  @{
 */
static void apply_buzzer_request(BuzzerRequest_t request,
                                 const ActuatorCommand_t *command,
                                 BuzzerRequest_t *mode,
                                 bool *buzzer_on,
                                 uint8_t *remaining,
                                 bool *gap_pending,
                                 TickType_t *duration_ticks,
                                 TickType_t *deadline)
{
    if (request == BUZZER_REQUEST_KEEP) {
        return;
    }
    if (request == BUZZER_REQUEST_STOP ||
        (request == BUZZER_REQUEST_PATTERN && command->beep_count == 0)) {
        *mode = BUZZER_REQUEST_STOP;
        *buzzer_on = false;
        *remaining = 0;
        *gap_pending = false;
        (void)gpio_set_level(BUZZER_PIN, 0);
        return;
    }

    *mode = request;
    *gap_pending = false;
    if (request == BUZZER_REQUEST_EMERGENCY) {
        *buzzer_on = true;
        *remaining = 0;
        *deadline = xTaskGetTickCount() + pdMS_TO_TICKS(80);
    } else {
        *remaining = command->beep_count;
        *duration_ticks = pdMS_TO_TICKS(command->beep_duration_ms);
        if (*duration_ticks == 0) {
            *duration_ticks = 1;
        }
        *buzzer_on = true;
        *deadline = xTaskGetTickCount() + *duration_ticks;
    }
    (void)gpio_set_level(BUZZER_PIN, 1);
}

static void vTaskActuators(void *pvParameters)
{
    (void)pvParameters;
    BuzzerRequest_t buzzer_mode = BUZZER_REQUEST_STOP;
    bool buzzer_on = false;
    bool gap_pending = false;
    uint8_t beeps_remaining = 0;
    TickType_t beep_duration_ticks = 1;
    TickType_t deadline = 0;

    for (;;) {
        TickType_t wait_ticks = portMAX_DELAY;
        if (buzzer_mode == BUZZER_REQUEST_EMERGENCY ||
            buzzer_mode == BUZZER_REQUEST_PATTERN) {
            TickType_t now_tick = xTaskGetTickCount();
            wait_ticks = ((int32_t)(deadline - now_tick) > 0)
                             ? deadline - now_tick
                             : 0;
        }

        ActuatorCommand_t command;
        if (xQueueReceive(xActuatorQueue, &command, wait_ticks) == pdPASS) {
            (void)gpio_set_level(HEATER_RELAY_PIN,
                                 command.heater_on ? RELAY_ON : RELAY_OFF);
            (void)gpio_set_level(AGITATOR_MOTOR_PIN,
                                 command.motor_on ? 1 : 0);
            (void)gpio_set_level(COOLING_FAN_PIN,
                                 command.fan_on ? 1 : 0);
            apply_buzzer_request(command.buzzer_request, &command,
                                 &buzzer_mode, &buzzer_on, &beeps_remaining,
                                 &gap_pending, &beep_duration_ticks, &deadline);
            continue;
        }

        TickType_t now_tick = xTaskGetTickCount();
        if (buzzer_mode == BUZZER_REQUEST_EMERGENCY) {
            buzzer_on = !buzzer_on;
            (void)gpio_set_level(BUZZER_PIN, buzzer_on ? 1 : 0);
            deadline = now_tick + pdMS_TO_TICKS(buzzer_on ? 80 : 920);
        } else if (buzzer_mode == BUZZER_REQUEST_PATTERN) {
            if (buzzer_on) {
                buzzer_on = false;
                (void)gpio_set_level(BUZZER_PIN, 0);
                if (beeps_remaining > 0) {
                    beeps_remaining--;
                }
                if (beeps_remaining == 0) {
                    buzzer_mode = BUZZER_REQUEST_STOP;
                } else {
                    gap_pending = true;
                    deadline = now_tick + pdMS_TO_TICKS(100);
                }
            } else if (gap_pending) {
                gap_pending = false;
                buzzer_on = true;
                (void)gpio_set_level(BUZZER_PIN, 1);
                deadline = now_tick + beep_duration_ticks;
            }
        }
    }
}

static void vTaskLCDDisplay(void *pvParameters)
{
    (void)pvParameters;
    esp_err_t result = lcd_init_parallel();
    if (result != ESP_OK) {
        ESP_LOGE("LCD", "No se pudo inicializar el LCD: %s",
                 esp_err_to_name(result));
        vTaskDelete(NULL);
        return;
    }

    for (;;) {
        Telemetry_t telemetry;
        if (xQueueReceive(xDisplayQueue, &telemetry, portMAX_DELAY) != pdPASS) {
            continue;
        }

        char line[32];
        if (telemetry.state == FSM_STATE_EMERGENCY) {
            (void)snprintf(line, sizeof(line), "! EMERGENCIA !");
            lcd_write_line(0, line);
            (void)snprintf(line, sizeof(line), "%3.0fC Enfriando",
                           (double)telemetry.temperature_c);
            lcd_write_line(1, line);
        } else if (telemetry.state == FSM_STATE_IDLE) {
            (void)snprintf(line, sizeof(line), "Hora: %s", telemetry.time_str);
            lcd_write_line(0, line);
            lcd_write_line(1, "Elija P1, P2 o P3");
        } else {
            int32_t minutes = telemetry.remaining_seconds / 60;
            int32_t seconds = telemetry.remaining_seconds % 60;
            if (telemetry.temp_status == ESP_OK) {
                (void)snprintf(line, sizeof(line), "%3.0fC %02ld:%02ldm %s",
                               (double)telemetry.temperature_c,
                               (long)minutes, (long)seconds,
                               telemetry.heater_on ? "*" : " ");
            } else {
                (void)snprintf(line, sizeof(line), "Err Termocupla");
            }
            lcd_write_line(0, line);
            (void)snprintf(line, sizeof(line), "P%ld:%3.0fC %s",
                           (long)telemetry.selected_profile,
                           (double)telemetry.target_temperature_c,
                           telemetry.time_str);
            lcd_write_line(1, line);
        }
    }
}

/**
 * @brief Único dueño de la MicroSD y de la publicación MQTT Store-and-Forward.
 */
static void vTaskSDLogger(void *pvParameters)
{
    (void)pvParameters;
    char payload[MQTT_JSON_BUFFER_SIZE];

    for (;;) {
        EventBits_t net_bits = xEventGroupGetBits(xNetEventGroup);
        bool mqtt_online = (mqtt_client_handle != NULL) &&
                           ((net_bits & NET_MQTT_CONNECTED_BIT) != 0U);

        if ((net_bits & NET_MQTT_RECONNECTED_BIT) != 0U) {
            (void)xEventGroupClearBits(xNetEventGroup, NET_MQTT_RECONNECTED_BIT);
            sd_sync_backoff_active = false;
        }

        if (!mqtt_online && sd_sync_in_progress) {
            if (sd_sync_unsaved_count > 0U) {
                sd_save_sync_offset(sd_sync_offset);
                sd_sync_unsaved_count = 0;
            }
            sd_sync_in_progress = false;
            ESP_LOGW("SD_SYNC",
                     "Conexión perdida durante la sincronización (offset %ld, pendientes %lu). Se reanudará al reconectar.",
                     sd_sync_offset, (unsigned long)sd_pending_rows_count);
        }

        /* Si hay pendientes en SD y el broker está en línea, drenar cada 80 ms */
        bool can_sync_now = false;
        TickType_t wait_ticks = portMAX_DELAY;
        if (sd_card_mounted && sd_has_pending && mqtt_online) {
            if (!sd_sync_backoff_active) {
                can_sync_now = true;
                wait_ticks = pdMS_TO_TICKS(SD_SYNC_STEP_MS);
            } else {
                TickType_t now_tick = xTaskGetTickCount();
                if ((int32_t)(now_tick - sd_sync_retry_after_tick) >= 0) {
                    sd_sync_backoff_active = false;
                    can_sync_now = true;
                    wait_ticks = pdMS_TO_TICKS(SD_SYNC_STEP_MS);
                } else {
                    wait_ticks = sd_sync_retry_after_tick - now_tick;
                }
            }
        }

        Telemetry_t telemetry;
        if (xQueueReceive(xSDQueue, &telemetry, wait_ticks) == pdPASS) {
            /* 1. Guardar SIEMPRE el histórico completo en /sdcard/tueste.csv (en todo tiempo) */
            bool saved_master = false;
            if (sd_card_mounted) {
                saved_master = sd_append_csv_row(SD_LOG_PATH, &telemetry);
                if (!saved_master) {
                    ESP_LOGW("SD", "Error escribiendo fila en %s.", SD_LOG_PATH);
                }
            }

            /* 2. Publicar en vivo solo si NO hay datos atrasados pendientes */
            bool sent_live = false;
            if (!sd_has_pending && mqtt_online) {
                int len = format_telemetry_json(&telemetry, payload, sizeof(payload));
                if (len > 0) {
                    sent_live = mqtt_publish_with_ack(payload, len);
                    if (!sent_live) {
                        sd_sync_backoff_active = true;
                        sd_sync_retry_after_tick =
                            xTaskGetTickCount() + pdMS_TO_TICKS(SD_SYNC_RETRY_BACKOFF_MS);
                    }
                }
            }

            if (sent_live) {
                ESP_LOGI("SD_MQTT",
                         "[EN VIVO] CSV (%s): %s | MQTT -> RPi: OK | %s %s | T=%.2f C",
                         SD_LOG_PATH,
                         sd_card_mounted ? (saved_master ? "OK" : "ERR") : "SIN SD",
                         telemetry.date_str, telemetry.time_str,
                         (double)telemetry.temperature_c);
            } else if (sd_card_mounted) {
                /* 3. Sin conexión o sincronizando: anexar a pendiente.csv en orden cronológico */
                if (sd_append_csv_row(SD_PENDING_PATH, &telemetry)) {
                    sd_pending_rows_count++;
                    if (!sd_has_pending) {
                        sd_has_pending = true;
                        sd_sync_in_progress = false;
                        ESP_LOGW("SD_SYNC",
                                 ">>> Raspberry Pi / MQTT desconectada. Respaldando datos en %s (el histórico %s sigue grabando).",
                                 SD_PENDING_PATH, SD_LOG_PATH);
                    }

                    if (sd_sync_in_progress && mqtt_online) {
                        ESP_LOGI("SD_SYNC",
                                 "[SINCRONIZANDO] Dato actual guardado en tueste.csv (%s) y encolado en pendiente.csv | %s %s | T=%.2f C | Pendientes: %lu",
                                 saved_master ? "OK" : "ERR",
                                 telemetry.date_str, telemetry.time_str,
                                 (double)telemetry.temperature_c,
                                 (unsigned long)sd_pending_rows_count);
                    } else {
                        ESP_LOGW("SD_OFFLINE",
                                 "[RPi DESCONECTADA] Guardado en tueste.csv (%s) y respaldo pendiente.csv | %s %s | T=%.2f C | Pendientes por sincronizar: %lu",
                                 saved_master ? "OK" : "ERR",
                                 telemetry.date_str, telemetry.time_str,
                                 (double)telemetry.temperature_c,
                                 (unsigned long)sd_pending_rows_count);
                    }
                } else {
                    ESP_LOGE("SD_SYNC", "No se pudo escribir respaldo en %s.",
                             SD_PENDING_PATH);
                }
            } else {
                ESP_LOGW("SD_MQTT",
                         "[SIN RPi Y SIN SD] Muestra no enviada ni respaldada (MicroSD no montada): %s %s | T=%.2f C",
                         telemetry.date_str, telemetry.time_str,
                         (double)telemetry.temperature_c);
            }
        } else if (can_sync_now) {
            /* Enviar una fila atrasada en estricto orden cronológico */
            sd_sync_one_pending_row(payload, sizeof(payload));
        }
    }
}
/** @} */

static void force_safe_outputs(void)
{
    (void)gpio_set_level(HEATER_RELAY_PIN, RELAY_OFF);
    (void)gpio_set_level(AGITATOR_MOTOR_PIN, 0);
    (void)gpio_set_level(COOLING_FAN_PIN, 0);
    (void)gpio_set_level(BUZZER_PIN, 0);
}

void app_main(void)
{
    ESP_LOGI(TAG, "Inicializando tostadora modular con MQTT + respaldo CSV en SD.");

    esp_err_t result = init_gpio();
    if (result != ESP_OK) {
        ESP_LOGE(TAG, "Fallo al configurar GPIO: %s", esp_err_to_name(result));
        force_safe_outputs();
        return;
    }

    result = init_i2c_bus();
    if (result != ESP_OK) {
        ESP_LOGE(TAG, "Fallo al inicializar I2C: %s", esp_err_to_name(result));
        force_safe_outputs();
        return;
    }

    result = init_spi_bus();
    if (result != ESP_OK) {
        ESP_LOGE(TAG, "Fallo al inicializar SPI2/SPI3 (MicroSD/MAX6675): %s",
                 esp_err_to_name(result));
        force_safe_outputs();
        return;
    }

    if (init_sd_card() != ESP_OK) {
        ESP_LOGW("SD", "MicroSD no disponible; operando solo en tiempo real por MQTT.");
    }

    xNetEventGroup = xEventGroupCreate();
    xButtonQueue   = create_queue(BUTTON_QUEUE_LENGTH, sizeof(ButtonEvent_t), "button");
    xTempQueue     = create_queue(SENSOR_QUEUE_LENGTH, sizeof(TemperatureMessage_t), "temperature");
    xTimeQueue     = create_queue(SENSOR_QUEUE_LENGTH, sizeof(TimeMessage_t), "time");
    xActuatorQueue = create_queue(ACTUATOR_QUEUE_LENGTH, sizeof(ActuatorCommand_t), "actuator");
    xDisplayQueue  = create_queue(DISPLAY_QUEUE_LENGTH, sizeof(Telemetry_t), "display");
    xSDQueue       = create_queue(SD_QUEUE_LENGTH, sizeof(Telemetry_t), "sd_mqtt");

    if (xNetEventGroup == NULL || xButtonQueue == NULL || xTempQueue == NULL ||
        xTimeQueue == NULL || xActuatorQueue == NULL || xDisplayQueue == NULL ||
        xSDQueue == NULL) {
        ESP_LOGE(TAG, "Falla al crear colas IPC.");
        force_safe_outputs();
        return;
    }

    result = init_wifi_and_mqtt();
    if (result != ESP_OK) {
        ESP_LOGW(TAG, "Wi-Fi/MQTT deshabilitado (%s); modo local activo.",
                 esp_err_to_name(result));
    }

    if ((result = create_task(vTaskTempSensor, "temp_sensor", 2048, 4)) != ESP_OK ||
        (result = create_task(vTaskRTCClock, "rtc_clock", 2048, 2)) != ESP_OK ||
        (result = create_task(vTaskSDLogger, "sd_mqtt_sync", 6144, 1)) != ESP_OK ||
        (result = create_task(vTaskLCDDisplay, "lcd_display", 3072, 3)) != ESP_OK ||
        (result = create_task(vTaskActuators, "actuators", 2048, 5)) != ESP_OK ||
        (result = create_task(vTaskButtons, "buttons", 2048, 6)) != ESP_OK ||
        (result = create_task(vTaskControlFSM, "control_fsm", 3072, 5)) != ESP_OK) {
        ESP_LOGE(TAG, "Inicio incompleto de tareas (%s).", esp_err_to_name(result));
        force_safe_outputs();
        return;
    }

    ESP_LOGI(TAG, "Las siete tareas de control, respaldo CSV y sincronización MQTT están activas.");
}
