package net.heberling.ismart.mqtt;

import static net.heberling.ismart.mqtt.MqttGatewayTopics.*;
import static net.heberling.ismart.mqtt.RefreshMode.FORCE;
import static net.heberling.ismart.mqtt.RefreshMode.PERIODIC;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import net.heberling.ismart.asn1.v1_1.entity.VinInfo;
import net.heberling.ismart.asn1.v2_1.Message;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusResp25857;
import net.heberling.ismart.asn1.v3_0.entity.OTA_ChrgMangDataResp;
import net.heberling.ismart.mqtt.carconfig.HVACSettings;
import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class VehicleState {

  private static final Logger LOGGER = LoggerFactory.getLogger(VehicleState.class);
  private static final long COMMAND_REFRESH_GRACE_SECONDS = 90;
  private final IMqttClient client;
  private final String mqttVINPrefix;
  private final Supplier<Clock> clockSupplier;
  private OffsetDateTime lastCarActivity;
  private OffsetDateTime lastCommandTime;
  private OffsetDateTime lastSuccessfulRefresh;
  private OffsetDateTime lastCarShutdown;
  private OffsetDateTime lastVehicleMessage;
  // Do not assume HV battery is active until confirmed by vehicle/charging status
  private boolean hvBatteryActive = false;
  private int consecutiveFailures = 0;
  private OffsetDateTime lastFailedRefresh;
  private boolean engineRunning = false;
  private boolean isCharging = false;
  private Long refreshPeriodActive;
  private Long refreshPeriodInactive;
  private Long refreshPeriodAfterShutdown;
  private RefreshMode refreshMode;
  private RefreshMode previousRefreshMode;
  private Integer remoteTemperature;
  private HVACSettings hvacSettings;
  private Integer remoteClimateStatus;
  private volatile boolean forceLiveRefresh;

  public VehicleState(IMqttClient client, String mqttAccountPrefix, String vin) {
    this(client, mqttAccountPrefix, vin, Clock::systemDefaultZone);
  }

  protected VehicleState(
      IMqttClient client, String mqttAccountPrefix, String vin, Supplier<Clock> clockSupplier) {
    this.client = client;
    this.mqttVINPrefix = mqttAccountPrefix + "/" + VEHICLES + "/" + vin;
    this.clockSupplier = clockSupplier;
    // Initialize lastCarShutdown to the past so the gateway doesn't trigger
    // the 10-minute active refresh grace period on startup when car is inactive
    lastCarShutdown = OffsetDateTime.now(clockSupplier.get()).minusHours(1);
  }

  public String getMqttVINPrefix() {
    return mqttVINPrefix;
  }

  public void handleVehicleStatusMessage(
      Message<OTA_RVMVehicleStatusResp25857> vehicleStatusResponseMessage) throws MqttException {
    Integer engineStatus =
        vehicleStatusResponseMessage.getApplicationData().getBasicVehicleStatus().getEngineStatus();
    // Thai MG EV reports engineStatus == 2 when started/running (vs 1 on some models, 0 when off).
    this.engineRunning = engineStatus != null && (engineStatus == 1 || engineStatus == 2);

    // isCharging evaluation using ExtendedData2 is disabled for Thai MG API
    // because it incorrectly returns >= 1 when not charging, causing 12V battery
    // drain. The actual isCharging state is updated via the fallback API method
    // updateChargingState().

    this.remoteClimateStatus =
        vehicleStatusResponseMessage
            .getApplicationData()
            .getBasicVehicleStatus()
            .getRemoteClimateStatus();

    LOGGER.info(
        "HV Battery evaluation - isCharging: {}, engineRunning: {}, remoteClimateStatus: {}",
        this.isCharging,
        this.engineRunning,
        this.remoteClimateStatus);

    // Publish remoteClimateStatus for debugging visibility
    MqttMessage climateStatusMsg =
        new MqttMessage(String.valueOf(this.remoteClimateStatus).getBytes(StandardCharsets.UTF_8));
    climateStatusMsg.setQos(0);
    climateStatusMsg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + CLIMATE_REMOTE_CLIMATE_STATE, climateStatusMsg);

    setHVBatteryActive(
        this.isCharging
            || this.engineRunning
            || (this.remoteClimateStatus != null && this.remoteClimateStatus >= 2));

    MqttMessage msg =
        new MqttMessage(
            SaicMqttGateway.toJSON(vehicleStatusResponseMessage).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(
        mqttVINPrefix
            + "/"
            + INTERNAL
            + "/"
            + vehicleStatusResponseMessage.getBody().getApplicationID()
            + "_"
            + vehicleStatusResponseMessage.getBody().getApplicationDataProtocolVersion()
            + "/json",
        msg);

    msg = new MqttMessage(String.valueOf(engineRunning).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_RUNNING, msg);

    msg = new MqttMessage(String.valueOf(isCharging).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_CHARGING, msg);

    Integer interiorTemperature =
        vehicleStatusResponseMessage
            .getApplicationData()
            .getBasicVehicleStatus()
            .getInteriorTemperature();
    if (interiorTemperature > -128) {
      msg = new MqttMessage(String.valueOf(interiorTemperature).getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + CLIMATE_INTERIOR_TEMPERATURE, msg);
    }

    Integer exteriorTemperature =
        vehicleStatusResponseMessage
            .getApplicationData()
            .getBasicVehicleStatus()
            .getExteriorTemperature();
    if (exteriorTemperature > -128) {
      msg = new MqttMessage(String.valueOf(exteriorTemperature).getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + CLIMATE_EXTERIOR_TEMPERATURE, msg);
    }

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getBasicVehicleStatus()
                            .getBatteryVoltage()
                        / 20.d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_AUXILIARY_BATTERY_VOLTAGE, msg);

    msg =
        new MqttMessage(
            SaicMqttGateway.toJSON(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getGpsPosition()
                        .getWayPoint()
                        .getPosition())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + LOCATION_POSITION, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getGpsPosition()
                            .getWayPoint()
                            .getSpeed()
                        / 10d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + LOCATION_SPEED, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getGpsPosition()
                            .getWayPoint()
                            .getHeading()
                        / 10d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + LOCATION_HEADING, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getLockStatus())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_LOCKED, msg);

    // todo check configuration for available doors
    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getDriverDoor())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_DRIVER, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getPassengerDoor())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_PASSENGER, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getRearLeftDoor())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_REAR_LEFT, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getRearRightDoor())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_REAR_RIGHT, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getBootStatus())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_BOOT, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getBonnetStatus())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DOORS_BONNET, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getBasicVehicleStatus()
                            .getFrontLeftTyrePressure()
                        * 2
                        / 100d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + TYRES_FRONT_LEFT_PRESSURE, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getBasicVehicleStatus()
                            .getFrontRrightTyrePressure()
                        * 2
                        / 100d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + TYRES_FRONT_RIGHT_PRESSURE, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getBasicVehicleStatus()
                            .getRearLeftTyrePressure()
                        * 2
                        / 100d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + TYRES_REAR_LEFT_PRESSURE, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                            .getApplicationData()
                            .getBasicVehicleStatus()
                            .getRearRightTyrePressure()
                        * 2
                        / 100d)
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + TYRES_REAR_RIGHT_PRESSURE, msg);

    msg = new MqttMessage(toRemoteClimate(remoteClimateStatus).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + CLIMATE_REMOTE_CLIMATE_STATE, msg);

    msg =
        new MqttMessage(
            String.valueOf(
                    vehicleStatusResponseMessage
                        .getApplicationData()
                        .getBasicVehicleStatus()
                        .getRmtHtdRrWndSt())
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + CLIMATE_BACK_WINDOW_HEAT, msg);

    if (vehicleStatusResponseMessage.getApplicationData().getBasicVehicleStatus().getMileage()
        > 0) {
      // sometimes mileage is 0, ignore such values
      msg =
          new MqttMessage(
              String.valueOf(
                      vehicleStatusResponseMessage
                              .getApplicationData()
                              .getBasicVehicleStatus()
                              .getMileage()
                          / 20.d)
                  .getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + DRIVETRAIN_MILEAGE, msg);

      // if the milage is 0, the electric range is also 0
      msg =
          new MqttMessage(
              String.valueOf(
                      vehicleStatusResponseMessage
                              .getApplicationData()
                              .getBasicVehicleStatus()
                              .getFuelRangeElec()
                          / 20.d)
                  .getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + DRIVETRAIN_RANGE, msg);
    }

    msg =
        new MqttMessage(OffsetDateTime.now(getClock()).toString().getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + REFRESH_LAST_VEHICLE_STATE, msg);
  }

  /**
   * Updates vehicle state from the /api.app/v1/vehicle/status/cache JSON payload without waking the
   * vehicle.
   */
  public void handleCachedVehicleStatus(JsonNode data) throws MqttException {
    if (data == null || data.isMissingNode() || data.isNull()) {
      return;
    }

    JsonNode basic = data.path("basicVehicleStatus");
    if (!basic.isMissingNode() && !basic.isNull()) {
      if (basic.hasNonNull("engineStatus")) {
        int engineStatus = basic.get("engineStatus").asInt();
        this.engineRunning = engineStatus == 1 || engineStatus == 2;
        publishRetained(DRIVETRAIN_RUNNING, String.valueOf(this.engineRunning));
      }

      if (basic.hasNonNull("remoteClimateStatus")) {
        this.remoteClimateStatus = basic.get("remoteClimateStatus").asInt();
        publishRetained(CLIMATE_REMOTE_CLIMATE_STATE, toRemoteClimate(this.remoteClimateStatus));
      }

      LOGGER.info(
          "Cached HV Battery evaluation - isCharging: {}, engineRunning: {}, remoteClimateStatus:"
              + " {}",
          this.isCharging,
          this.engineRunning,
          this.remoteClimateStatus);

      setHVBatteryActive(
          this.isCharging
              || this.engineRunning
              || (this.remoteClimateStatus != null && this.remoteClimateStatus >= 2));

      publishIntIfPresent(basic, "lockStatus", DOORS_LOCKED);
      publishIntIfPresent(basic, "bootStatus", DOORS_BOOT);
      publishIntIfPresent(basic, "bonnetStatus", DOORS_BONNET);
      publishBoolIfNonZero(basic, "driverDoor", DOORS_DRIVER);
      publishBoolIfNonZero(basic, "passengerDoor", DOORS_PASSENGER);
      publishBoolIfNonZero(basic, "rearLeftDoor", DOORS_REAR_LEFT);
      publishBoolIfNonZero(basic, "rearRightDoor", DOORS_REAR_RIGHT);

      if (basic.hasNonNull("batteryVoltage") && basic.get("batteryVoltage").asInt() > 0) {
        publishRetained(
            DRIVETRAIN_AUXILIARY_BATTERY_VOLTAGE,
            String.valueOf(basic.get("batteryVoltage").asInt() / 10.d));
      }

      if (basic.hasNonNull("interiorTemperature")) {
        int temp = basic.get("interiorTemperature").asInt();
        if (temp > -50 && temp < 85) {
          publishRetained(CLIMATE_INTERIOR_TEMPERATURE, String.valueOf(temp));
        }
      }

      if (basic.hasNonNull("exteriorTemperature")) {
        int temp = basic.get("exteriorTemperature").asInt();
        if (temp > -50 && temp < 85) {
          publishRetained(CLIMATE_EXTERIOR_TEMPERATURE, String.valueOf(temp));
        }
      }

      publishTyrePressureIfPresent(basic, "frontLeftTyrePressure", TYRES_FRONT_LEFT_PRESSURE);
      publishTyrePressureIfPresent(basic, "frontRightTyrePressure", TYRES_FRONT_RIGHT_PRESSURE);
      publishTyrePressureIfPresent(basic, "rearLeftTyrePressure", TYRES_REAR_LEFT_PRESSURE);
      publishTyrePressureIfPresent(basic, "rearRightTyrePressure", TYRES_REAR_RIGHT_PRESSURE);

      if (basic.hasNonNull("mileage") && basic.get("mileage").asLong() > 0) {
        publishRetained(DRIVETRAIN_MILEAGE, String.valueOf(basic.get("mileage").asLong() / 10.d));
      }
    }

    JsonNode wayPoint = data.path("gpsPosition").path("wayPoint");
    JsonNode position = wayPoint.path("position");
    if (!position.isMissingNode()
        && !position.isNull()
        && position.hasNonNull("latitude")
        && position.hasNonNull("longitude")
        && position.get("latitude").asLong() != 0
        && position.get("longitude").asLong() != 0) {
      publishRetained(LOCATION_POSITION, position.toString());
      if (wayPoint.hasNonNull("speed")) {
        publishRetained(LOCATION_SPEED, String.valueOf(wayPoint.get("speed").asDouble() / 10.d));
      }
      if (wayPoint.hasNonNull("heading")) {
        publishRetained(
            LOCATION_HEADING, String.valueOf(wayPoint.get("heading").asDouble() / 10.d));
      }
    }

    publishRetained(REFRESH_LAST_VEHICLE_STATE, OffsetDateTime.now(getClock()).toString());
  }

  public boolean isEngineRunning() {
    return engineRunning;
  }

  public boolean consumeForceLiveRefresh() {
    boolean val = forceLiveRefresh;
    forceLiveRefresh = false;
    return val;
  }

  private void publishBoolIfNonZero(JsonNode node, String field, String topicSuffix)
      throws MqttException {
    if (node.hasNonNull(field)) {
      publishRetained(topicSuffix, String.valueOf(node.get(field).asInt() != 0));
    }
  }

  private void publishIntIfPresent(JsonNode node, String field, String topicSuffix)
      throws MqttException {
    if (node.hasNonNull(field)) {
      publishRetained(topicSuffix, String.valueOf(node.get(field).asInt()));
    }
  }

  private void publishTyrePressureIfPresent(JsonNode node, String field, String topicSuffix)
      throws MqttException {
    if (node.hasNonNull(field)) {
      publishRetained(topicSuffix, String.valueOf(node.get(field).asInt() * 4 / 100d));
    }
  }

  private void publishRetained(String topicSuffix, String value) throws MqttException {
    MqttMessage msg = new MqttMessage(value.getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + topicSuffix, msg);
  }

  private static String toRemoteClimate(Integer remoteClimateStatus) {
    switch (remoteClimateStatus) {
      case 0:
        return "off";
      case 1:
        return "blowingOnly";
      case 2:
        return "on";
      case 5:
        return "front";
      default:
        return "unknown (" + remoteClimateStatus + ")";
    }
  }

  public void updateChargingState(boolean isCharging) throws MqttException {
    this.isCharging = isCharging;
    setHVBatteryActive(
        this.isCharging
            || this.engineRunning
            || (this.remoteClimateStatus != null && this.remoteClimateStatus >= 2));
  }

  public void handleChargeStatusMessage(
      net.heberling.ismart.asn1.v3_0.Message<OTA_ChrgMangDataResp> chargingStatusResponseMessage)
      throws MqttException {
    MqttMessage msg =
        new MqttMessage(
            SaicMqttGateway.toJSON(chargingStatusResponseMessage).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(
        mqttVINPrefix
            + "/"
            + INTERNAL
            + "/"
            + chargingStatusResponseMessage.getBody().getApplicationID()
            + "_"
            + chargingStatusResponseMessage.getBody().getApplicationDataProtocolVersion()
            + "/json",
        msg);

    double current =
        chargingStatusResponseMessage.getApplicationData().getBmsPackCrnt() * 0.05d - 1000.0d;
    msg = new MqttMessage((String.valueOf(current)).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_CURRENT, msg);

    double voltage =
        (double) chargingStatusResponseMessage.getApplicationData().getBmsPackVol() * 0.25d;
    msg = new MqttMessage((String.valueOf(voltage)).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_VOLTAGE, msg);

    int remainingChargingTime = 0;
    if (chargingStatusResponseMessage.getApplicationData().getChargeStatus().getChargingGunState()
        && current < 0) {
      remainingChargingTime =
          chargingStatusResponseMessage.getApplicationData().getChrgngRmnngTime() * 60;
    }
    msg = new MqttMessage((String.valueOf(remainingChargingTime)).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_REMAINING_CHARGING_TIME, msg);

    double power = current * voltage / 1000d;
    msg = new MqttMessage((String.valueOf(power)).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_POWER, msg);

    msg =
        new MqttMessage(
            (String.valueOf(
                    chargingStatusResponseMessage
                        .getApplicationData()
                        .getChargeStatus()
                        .getChargingGunState()))
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_CHARGER_CONNECTED, msg);

    msg =
        new MqttMessage(
            (String.valueOf(
                    chargingStatusResponseMessage
                        .getApplicationData()
                        .getChargeStatus()
                        .getChargingType()))
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_CHARGING_TYPE, msg);

    msg =
        new MqttMessage(
            (String.valueOf(
                    chargingStatusResponseMessage.getApplicationData().getBmsPackSOCDsp() / 10d))
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_SOC, msg);

    msg =
        new MqttMessage(OffsetDateTime.now(getClock()).toString().getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + REFRESH_LAST_CHARGE_STATE, msg);
  }

  public void notifyCarActivityTime(OffsetDateTime now, boolean force) throws MqttException {
    // if the car activity changed, notify the channel
    if (lastCarActivity == null || force || lastCarActivity.isBefore(now)) {
      lastCarActivity = now;
      MqttMessage msg =
          new MqttMessage(lastCarActivity.toString().getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + REFRESH_LAST_ACTIVITY, msg);
    }
  }

  public void notifyCommandTime(OffsetDateTime now) {
    if (lastCommandTime == null || lastCommandTime.isBefore(now)) {
      lastCommandTime = now;
    }
  }

  public void notifyMessage(SaicMessage message) throws MqttException {
    if (lastVehicleMessage == null || message.getMessageTime().isAfter(lastVehicleMessage)) {
      // only publish the latest message
      MqttMessage msg =
          new MqttMessage(SaicMqttGateway.toJSON(message).getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + INFO_LAST_MESSAGE, msg);
      lastVehicleMessage = message.getMessageTime();
    }
    // something happened, better check the vehicle state
    notifyCarActivityTime(message.getMessageTime(), false);
  }

  public boolean shouldRefresh() {
    switch (refreshMode) {
      case OFF:
        return false;
      case FORCE:
        LOGGER.info("Refreshing due to force mode");
        forceLiveRefresh = true;
        setRefreshMode(previousRefreshMode);
        return true;
      case PERIODIC:
      default:
        OffsetDateTime now = OffsetDateTime.now(getClock());
        if (isInFailureBackoff(now)) {
          return false;
        }
        if (previousRefreshMode == FORCE) {
          LOGGER.info("Refreshing due to previous force mode");
          previousRefreshMode = null;
          return true;
        }
        if (lastSuccessfulRefresh == null) {
          LOGGER.info("Refreshing due to unset last successful refresh");
          markSuccessfulRefresh();
          return true;
        }
        if (lastCarActivity != null && lastCarActivity.isAfter(lastSuccessfulRefresh)) {
          LOGGER.info("Refreshing due to last car activity after last successful refresh");
          return true;
        }
        boolean withinCommandGrace =
            lastCommandTime != null
                && lastCommandTime.plusSeconds(COMMAND_REFRESH_GRACE_SECONDS).isAfter(now);
        if (hvBatteryActive
            || withinCommandGrace
            || lastCarShutdown.plus(refreshPeriodAfterShutdown, ChronoUnit.SECONDS).isAfter(now)) {
          final boolean ret =
              lastSuccessfulRefresh.isBefore(now.minus(refreshPeriodActive, ChronoUnit.SECONDS));
          if (ret) {
            LOGGER.info("Refreshing due to active car period elapsed");
          }
          return ret;
        } else {
          final boolean ret =
              lastSuccessfulRefresh.isBefore(now.minus(refreshPeriodInactive, ChronoUnit.SECONDS));
          if (ret) {
            LOGGER.info("Refreshing due to in-active car period elapsed");
          }
          return ret;
        }
    }
  }

  public void setHVBatteryActive(boolean hvBatteryActive) throws MqttException {
    if (!hvBatteryActive && this.hvBatteryActive) {
      this.lastCarShutdown = OffsetDateTime.now(getClock());
      LOGGER.info("Car shutdown detected: {}", lastCarShutdown);

      MqttMessage msg =
          new MqttMessage(lastCarShutdown.toString().getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + REFRESH_LAST_CAR_SHUTDOWN, msg);
    }
    this.hvBatteryActive = hvBatteryActive;

    MqttMessage msg =
        new MqttMessage(SaicMqttGateway.toJSON(hvBatteryActive).getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + DRIVETRAIN_HV_BATTERY_ACTIVE, msg);

    if (hvBatteryActive) {
      notifyCarActivityTime(OffsetDateTime.now(getClock()), true);
    }
  }

  public void configure(VinInfo vinInfo) throws MqttException {
    MqttMessage msg =
        new MqttMessage(vinInfo.getModelConfigurationJsonStr().getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(mqttVINPrefix + "/" + INTERNAL_CONFIGURATION_RAW, msg);
    for (String c : vinInfo.getModelConfigurationJsonStr().split(";")) {
      Map<String, String> map = new HashMap<>();
      for (String e : c.split(",")) {
        map.put(e.split(":")[0], e.split(":")[1]);
      }
      msg = new MqttMessage(map.get("value").getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(true);
      client.publish(mqttVINPrefix + "/" + INFO_CONFIGURATION + "/" + map.get("code"), msg);
    }
  }

  public void setRefreshPeriodActive(long refreshPeriodActive) {
    if (this.refreshPeriodActive == null || this.refreshPeriodActive != refreshPeriodActive) {
      MqttMessage mqttMessage =
          new MqttMessage(String.valueOf(refreshPeriodActive).getBytes(StandardCharsets.UTF_8));
      try {
        mqttMessage.setRetained(true);
        this.client.publish(this.mqttVINPrefix + "/" + REFRESH_PERIOD_ACTIVE, mqttMessage);
      } catch (MqttException e) {
        throw new MqttGatewayException("Error publishing message: " + mqttMessage, e);
      }
    }
    this.refreshPeriodActive = refreshPeriodActive;
  }

  public void setRefreshPeriodInactive(long refreshPeriodInactive) {
    if (this.refreshPeriodInactive == null || this.refreshPeriodInactive != refreshPeriodInactive) {
      MqttMessage mqttMessage =
          new MqttMessage(String.valueOf(refreshPeriodInactive).getBytes(StandardCharsets.UTF_8));
      try {
        mqttMessage.setRetained(true);
        this.client.publish(this.mqttVINPrefix + "/" + REFRESH_PERIOD_INACTIVE, mqttMessage);
      } catch (MqttException e) {
        throw new MqttGatewayException("Error publishing message: " + mqttMessage, e);
      }
    }
    this.refreshPeriodInactive = refreshPeriodInactive;
  }

  public void setRefreshMode(RefreshMode refreshMode) {
    if (this.refreshMode == null || this.refreshMode != refreshMode) {
      LOGGER.info("Setting refresh mode to {}", refreshMode.getStringValue());

      if (refreshMode != FORCE) {
        // never send force mode to MQTT.
        // If we get restarted while force mode is active, the configuration from MQTT
        // feature would enable force mode permanently and polling of the car never
        // stops
        MqttMessage mqttMessage =
            new MqttMessage(refreshMode.getStringValue().getBytes(StandardCharsets.UTF_8));
        try {
          mqttMessage.setRetained(true);
          this.client.publish(this.mqttVINPrefix + "/" + REFRESH_MODE, mqttMessage);
        } catch (MqttException e) {
          throw new MqttGatewayException("Error publishing message: " + mqttMessage, e);
        }
      }
      this.previousRefreshMode = this.refreshMode;
      this.refreshMode = refreshMode;
    } else {
      LOGGER.info("Keeping refresh mode {}", refreshMode.getStringValue());
    }
  }

  public RefreshMode getRefreshMode() {
    return this.refreshMode;
  }

  private boolean isInFailureBackoff(OffsetDateTime now) {
    if (consecutiveFailures <= 0 || lastFailedRefresh == null) {
      return false;
    }
    return now.isBefore(lastFailedRefresh.plusSeconds(getFailureBackoffSeconds()));
  }

  public long getFailureBackoffSeconds() {
    if (consecutiveFailures <= 0) {
      return 0;
    }
    // Exponential backoff: 30s, 60s, 120s, 240s, 480s, 960s, 1920s, capped at 3600s (1 hour)
    long backoff = 30L << Math.min(consecutiveFailures - 1, 7);
    return Math.min(3600L, backoff);
  }

  public void markRefreshFailed() throws MqttException {
    consecutiveFailures++;
    lastFailedRefresh = OffsetDateTime.now(getClock());
    if (previousRefreshMode == FORCE) {
      previousRefreshMode = null;
    }
    LOGGER.warn(
        "Refresh failed ({} consecutive failures). Next retry after {}s.",
        consecutiveFailures,
        getFailureBackoffSeconds());
    if (consecutiveFailures >= 5 && hvBatteryActive) {
      LOGGER.warn(
          "Too many consecutive refresh failures ({}); marking HV battery inactive to protect 12V"
              + " battery.",
          consecutiveFailures);
      setHVBatteryActive(false);
    }
  }

  public void markSuccessfulRefresh() {
    this.consecutiveFailures = 0;
    this.lastFailedRefresh = null;
    this.lastSuccessfulRefresh = OffsetDateTime.now(getClock());
    LOGGER.info("Refreshing vehicle status succeeded...");
    LOGGER.info("Last successful refresh: {}", lastSuccessfulRefresh);
    MqttMessage mqttMessage =
        new MqttMessage(lastSuccessfulRefresh.toString().getBytes(StandardCharsets.UTF_8));
    try {
      mqttMessage.setRetained(true);
      this.client.publish(this.mqttVINPrefix + "/" + REFRESH_LAST_SUCCESSFULL_REFRESH, mqttMessage);
    } catch (MqttException e) {
      throw new MqttGatewayException("Error publishing message: " + mqttMessage, e);
    }
  }

  public void setRefreshPeriodAfterShutdown(long refreshPeriodAfterShutdown) {
    if (this.refreshPeriodAfterShutdown == null
        || this.refreshPeriodAfterShutdown != refreshPeriodAfterShutdown) {

      MqttMessage mqttMessage =
          new MqttMessage(
              String.valueOf(refreshPeriodAfterShutdown).getBytes(StandardCharsets.UTF_8));
      try {
        mqttMessage.setRetained(true);
        this.client.publish(this.mqttVINPrefix + "/" + REFRESH_PERIOD_INACTIVE_GRACE, mqttMessage);
      } catch (MqttException e) {
        throw new MqttGatewayException("Error publishing message: " + mqttMessage, e);
      }
    }
    this.refreshPeriodAfterShutdown = refreshPeriodAfterShutdown;
  }

  public void setRemoteTemperature(int remoteTemperature) {
    if (hvacSettings != null) {
      remoteTemperature = hvacSettings.normalizeTemperature(remoteTemperature);
    }
    if (this.remoteTemperature == null || this.remoteTemperature != remoteTemperature) {
      MqttMessage mqttMessage =
          new MqttMessage(String.valueOf(remoteTemperature).getBytes(StandardCharsets.UTF_8));
      try {
        mqttMessage.setRetained(true);
        this.client.publish(this.mqttVINPrefix + "/" + CLIMATE_REMOTE_TEMPERATURE, mqttMessage);
      } catch (MqttException e) {
        throw new MqttGatewayException("Error publishing message: " + mqttMessage, e);
      }
    }
    this.remoteTemperature = remoteTemperature;
  }

  public boolean isComplete() {
    return refreshPeriodActive != null
        && refreshPeriodInactive != null
        && refreshPeriodAfterShutdown != null
        && refreshMode != null
        && remoteTemperature != null;
  }

  public void configureMissing() {
    if (refreshPeriodActive == null) {
      setRefreshPeriodActive(30L);
    }
    if (refreshPeriodInactive == null) {
      setRefreshPeriodInactive(86400L);
    }
    if (refreshPeriodAfterShutdown == null) {
      setRefreshPeriodAfterShutdown(600L);
    }
    if (refreshMode == null) {
      setRefreshMode(PERIODIC);
    }
    if (remoteTemperature == null) {
      setRemoteTemperature(22);
    }
  }

  public void configure(String topic, MqttMessage message) {
    switch (topic) {
      case REFRESH_MODE:
        RefreshMode.get(message.toString())
            .ifPresentOrElse(
                this::setRefreshMode,
                () -> {
                  throw new MqttGatewayException("Unsupported payload " + message);
                });
        break;
      case REFRESH_PERIOD_ACTIVE:
        try {
          long value = Long.parseLong(message.toString());
          setRefreshPeriodActive(value);
        } catch (NumberFormatException e) {
          throw new MqttGatewayException("Error setting value for payload: " + message);
        }
        break;
      case REFRESH_PERIOD_INACTIVE:
        try {
          long value = Long.parseLong(message.toString());
          setRefreshPeriodInactive(value);
        } catch (NumberFormatException e) {
          throw new MqttGatewayException("Error setting value for payload: " + message);
        }
        break;
      case REFRESH_PERIOD_INACTIVE_GRACE:
        try {
          long value = Long.parseLong(message.toString());
          setRefreshPeriodAfterShutdown(value);
        } catch (NumberFormatException e) {
          throw new MqttGatewayException("Error setting value for payload: " + message);
        }
        break;
      case CLIMATE_REMOTE_TEMPERATURE:
        try {
          int temperature = Integer.parseInt(message.toString());
          setRemoteTemperature(temperature);
        } catch (NumberFormatException e) {
          throw new MqttGatewayException("Error setting value for payload: " + message);
        }
        if (Objects.nonNull(remoteClimateStatus) && remoteClimateStatus > 0) {
          // TODO send ACC command to car
        }
        break;
      default:
        throw new MqttGatewayException("Unsupported topic " + topic);
    }
  }

  private Clock getClock() {
    return clockSupplier.get();
  }

  public int getRemoteTemperature() {
    return remoteTemperature;
  }

  public void setHvacSettings(HVACSettings hvacSettings) {
    this.hvacSettings = hvacSettings;
  }
}
