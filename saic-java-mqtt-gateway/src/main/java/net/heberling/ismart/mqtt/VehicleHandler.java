package net.heberling.ismart.mqtt;

import static net.heberling.ismart.mqtt.MqttGatewayTopics.*;
import static net.heberling.ismart.mqtt.RefreshMode.FORCE;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import net.heberling.ismart.Client;
import net.heberling.ismart.abrp.ABRP;
import net.heberling.ismart.asn1.v1_1.entity.VinInfo;
import net.heberling.ismart.asn1.v2_1.MessageCoder;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVCReq;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVCStatus25857;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleChargingStatusResp;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusReq;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusResp25857;
import net.heberling.ismart.asn1.v2_1.entity.RvcReqParam;
import net.heberling.ismart.asn1.v2_1.entity.RvsChargingStatus;
import net.heberling.ismart.asn1.v3_0.Message;
import net.heberling.ismart.asn1.v3_0.entity.OTA_ChrgCtrlReq;
import net.heberling.ismart.asn1.v3_0.entity.OTA_ChrgCtrlStsResp;
import net.heberling.ismart.asn1.v3_0.entity.OTA_ChrgMangDataResp;
import net.heberling.ismart.mqtt.carconfig.HVACSettings;
import net.heberling.ismart.mqtt.carconfig.HVACSettingsFactory;
import org.eclipse.paho.client.mqttv3.IMqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class VehicleHandler {

  private static final Logger LOGGER = LoggerFactory.getLogger(VehicleHandler.class);
  private final URI saicUri;
  private final String uid;
  private final String token;
  private final VinInfo vinInfo;
  private final SaicMqttGateway saicMqttGateway;
  private final IMqttClient client;

  private final VehicleState vehicleState;
  private final String saicPin;
  private final HVACSettings hvacSettings;

  public VehicleHandler(
      SaicMqttGateway saicMqttGateway,
      IMqttClient client,
      URI saicUri,
      String uid,
      String token,
      String mqttAccountPrefix,
      VinInfo vinInfo,
      VehicleState vehicleState,
      String saicPin) {

    this.saicMqttGateway = saicMqttGateway;
    this.client = client;
    this.saicUri = saicUri;
    this.uid = uid;
    this.token = token;
    this.vinInfo = vinInfo;
    this.vehicleState = vehicleState;
    this.saicPin = saicPin;
    this.hvacSettings = HVACSettingsFactory.getHVACSettingsFrom(saicUri, vinInfo.getSeries());
    vehicleState.setHvacSettings(hvacSettings);
  }

  void handleVehicle() throws MqttException, IOException {
    vehicleState.configure(vinInfo);
    // we just got started, force some updates
    OffsetDateTime startTime = OffsetDateTime.now();
    vehicleState.notifyCarActivityTime(startTime, true);
    while (true) {
      if (!vehicleState.isComplete() && OffsetDateTime.now().isAfter(startTime.plusSeconds(10))) {
        vehicleState.configureMissing();
      }
      if (vehicleState.isComplete() && vehicleState.shouldRefresh()) {

        try {

          OTA_RVMVehicleStatusResp25857 vehicleStatus =
              updateVehicleStatus(uid, token, vinInfo.getVin());

          OTA_ChrgMangDataResp chargeStatus = updateChargeStatus(uid, token, vinInfo.getVin());
          final String abrpApiKey = saicMqttGateway.getAbrpApiKey();
          final String abrpUserToken = saicMqttGateway.getAbrpUserToken(vinInfo.getVin());
          if (abrpApiKey != null && abrpUserToken != null && vehicleStatus != null) {
            String abrpResponse =
                ABRP.updateAbrp(abrpApiKey, abrpUserToken, vehicleStatus, chargeStatus);
            MqttMessage msg = new MqttMessage(abrpResponse.getBytes(StandardCharsets.UTF_8));
            msg.setQos(0);
            msg.setRetained(true);
            client.publish(vehicleState.getMqttVINPrefix() + "/" + INTERNAL_ABRP, msg);
          }
          if (Objects.isNull(chargeStatus)) {
            updateFallbackChargeStateData(vehicleStatus);
          }
          vehicleState.markSuccessfulRefresh();

        } catch (MqttGatewayException e) {
          LOGGER.warn(e.getMessage());
          try {
            Thread.sleep(10000);
          } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
          }
        }

      } else {
        try {
          // car not active, wait a second
          Thread.sleep(1000);
        } catch (InterruptedException e) {
          throw new RuntimeException(e);
        }
      }
    }
  }

  private void updateFallbackChargeStateData(OTA_RVMVehicleStatusResp25857 vehicleStatus)
      throws MqttException {
    LOGGER.warn("Extracting SOC from vehicle status as charge state update failed...");
    MqttMessage msg =
        new MqttMessage(
            vehicleStatus
                .getBasicVehicleStatus()
                .getExtendedData1()
                .toString()
                .getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(vehicleState.getMqttVINPrefix() + "/" + DRIVETRAIN_SOC, msg);
  }

  private OTA_RVMVehicleStatusResp25857 updateVehicleStatus(String uid, String token, String vin)
      throws IOException, MqttException {
    MessageCoder<OTA_RVMVehicleStatusReq> otaRvmVehicleStatusReqMessageCoder =
        new MessageCoder<>(OTA_RVMVehicleStatusReq.class);

    OTA_RVMVehicleStatusReq otaRvmVehicleStatusReq = new OTA_RVMVehicleStatusReq();
    otaRvmVehicleStatusReq.setVehStatusReqType(2);
    net.heberling.ismart.asn1.v2_1.Message<OTA_RVMVehicleStatusReq> vehicleStatusRequestMessage =
        otaRvmVehicleStatusReqMessageCoder.initializeMessage(
            uid, token, vin, "511", 513, 1, otaRvmVehicleStatusReq);

    String vehicleStatusRequest =
        otaRvmVehicleStatusReqMessageCoder.encodeRequest(vehicleStatusRequestMessage);

    String vehicleStatusResponse =
        Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), vehicleStatusRequest);

    net.heberling.ismart.asn1.v2_1.Message<OTA_RVMVehicleStatusResp25857>
        vehicleStatusResponseMessage =
            new net.heberling.ismart.asn1.v2_1.MessageCoder<>(OTA_RVMVehicleStatusResp25857.class)
                .decodeResponse(vehicleStatusResponse);

    // we get an eventId back...
    vehicleStatusRequestMessage
        .getBody()
        .setEventID(vehicleStatusResponseMessage.getBody().getEventID());
    // ... use that to request the data again, until we have it
    while (vehicleStatusResponseMessage.getApplicationData() == null) {
      try {
        Thread.sleep(3000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }

      if (vehicleStatusResponseMessage.getBody().isErrorMessagePresent()) {

        if (vehicleStatusResponseMessage.getBody().getResult() == 2) {
          // TODO: relogn
        }

        throw new MqttGatewayException(
            "Refreshing Vehicle State from SAIC API failed with message: "
                + new String(
                    vehicleStatusResponseMessage.getBody().getErrorMessage(),
                    StandardCharsets.UTF_8));
      }

      vehicleStatusRequestMessage.getBody().setUid(uid);
      vehicleStatusRequestMessage.getBody().setToken(token);

      SaicMqttGateway.fillReserved(vehicleStatusRequestMessage.getReserved());

      vehicleStatusRequest =
          otaRvmVehicleStatusReqMessageCoder.encodeRequest(vehicleStatusRequestMessage);

      vehicleStatusResponse =
          Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), vehicleStatusRequest);

      vehicleStatusResponseMessage =
          new net.heberling.ismart.asn1.v2_1.MessageCoder<>(OTA_RVMVehicleStatusResp25857.class)
              .decodeResponse(vehicleStatusResponse);

      LOGGER.debug(
          SaicMqttGateway.toJSON(
              SaicMqttGateway.anonymized(
                  new net.heberling.ismart.asn1.v2_1.MessageCoder<>(
                      OTA_RVMVehicleStatusResp25857.class),
                  vehicleStatusResponseMessage)));
    }

    vehicleState.handleVehicleStatusMessage(vehicleStatusResponseMessage);
    return vehicleStatusResponseMessage.getApplicationData();
  }

  private OTA_ChrgMangDataResp updateChargeStatus(String uid, String token, String vin)
      throws IOException, MqttException {

    // THAI MG FIX: Use v2.0 OTA protocol (Application ID 511, messageID 8) to get EV charging
    // status, matching the MG iSmart app behavior. The v3.0 API (/ota.mpv30, AID 516) fails on
    // Thai MG servers with "การเรียกตำแหน่ง/ข้อมูลรถยนต์ล้มเหลว".
    try {
      net.heberling.ismart.asn1.v2_1.MessageCoder<OTA_RVMVehicleChargingStatusResp>
          chargingStatusCoder =
              new net.heberling.ismart.asn1.v2_1.MessageCoder<>(
                  OTA_RVMVehicleChargingStatusResp.class);

      // App sends: applicationId="511", messageID=8, protocolVersion=513, no request body
      net.heberling.ismart.asn1.v2_1.Message<OTA_RVMVehicleChargingStatusResp>
          chargingStatusMessage =
              chargingStatusCoder.initializeMessage(uid, token, vin, "511", 513, 8, null);

      String chargingStatusRequestMessage =
          chargingStatusCoder.encodeRequest(chargingStatusMessage);

      String chargingStatusResponse =
          Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), chargingStatusRequestMessage);

      net.heberling.ismart.asn1.v2_1.Message<OTA_RVMVehicleChargingStatusResp>
          chargingStatusResponseMessage =
              chargingStatusCoder.decodeResponse(chargingStatusResponse);

      // Poll until we get application data (same pattern as the app)
      int retries = 0;
      while (chargingStatusResponseMessage.getApplicationData() == null && retries < 5) {
        if (chargingStatusResponseMessage.getBody().isErrorMessagePresent()) {
          LOGGER.warn(
              "EV Charging status (v2.0) error: {}",
              new String(
                  chargingStatusResponseMessage.getBody().getErrorMessage(),
                  StandardCharsets.UTF_8));
          break;
        }

        try {
          Thread.sleep(3000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }

        SaicMqttGateway.fillReserved(chargingStatusMessage.getReserved());

        if (chargingStatusResponseMessage.getBody().getResult() == 0) {
          chargingStatusMessage
              .getBody()
              .setEventID(chargingStatusResponseMessage.getBody().getEventID());
        } else {
          chargingStatusMessage.getBody().setEventID(0);
        }

        chargingStatusRequestMessage = chargingStatusCoder.encodeRequest(chargingStatusMessage);
        chargingStatusResponse =
            Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), chargingStatusRequestMessage);
        chargingStatusResponseMessage = chargingStatusCoder.decodeResponse(chargingStatusResponse);
        retries++;
      }

      OTA_RVMVehicleChargingStatusResp chargingResp =
          chargingStatusResponseMessage.getApplicationData();
      if (chargingResp != null && chargingResp.getVehicleChargingStatus() != null) {
        RvsChargingStatus cs = chargingResp.getVehicleChargingStatus();

        LOGGER.info(
            "Got EV charging status via v2.0 OTA: SOC={}, chargingState={}, range={}",
            cs.getPowerLevelPrc(),
            cs.getChargingState(),
            cs.getFuelRange());

        // Publish charging data to MQTT topics
        if (cs.getPowerLevelPrc() != null) {
          publishMqttValue(DRIVETRAIN_SOC, String.valueOf(cs.getPowerLevelPrc()));
        }
        if (cs.getChargingState() != null) {
          publishMqttValue(DRIVETRAIN_CHARGING, String.valueOf(cs.getChargingState()));
        }
        if (cs.getChargingCurrent() != null) {
          publishMqttValue(DRIVETRAIN_CURRENT, String.valueOf(cs.getChargingCurrent()));
        }
        if (cs.getChargingVoltage() != null) {
          publishMqttValue(DRIVETRAIN_VOLTAGE, String.valueOf(cs.getChargingVoltage()));
        }
        if (cs.getFuelRange() != null) {
          publishMqttValue(DRIVETRAIN_RANGE, String.valueOf(cs.getFuelRange()));
        }
        if (cs.getChargingDuration() != null) {
          publishMqttValue(DRIVETRAIN_CHARGING_DURATION, String.valueOf(cs.getChargingDuration()));
        }
        if (cs.getLastChargeEndingPower() != null) {
          publishMqttValue(
              DRIVETRAIN_LAST_CHARGE_ENDING_POWER, String.valueOf(cs.getLastChargeEndingPower()));
        }
        if (cs.getTotalBatteryCapacity() != null) {
          publishMqttValue(
              DRIVETRAIN_TOTAL_BATTERY_CAPACITY, String.valueOf(cs.getTotalBatteryCapacity()));
        }
        if (cs.getMileage() != null) {
          publishMqttValue(DRIVETRAIN_MILEAGE, String.valueOf(cs.getMileage()));
        }
        if (cs.getRealtimePower() != null) {
          publishMqttValue(DRIVETRAIN_POWER, String.valueOf(cs.getRealtimePower()));
        }

        // Also publish full JSON for debugging
        publishMqttValue(
            MqttGatewayTopics.INFO + "/rawChargingInfo", SaicMqttGateway.toJSON(chargingResp));
      }
    } catch (Exception e) {
      LOGGER.warn("EV Charging status via v2.0 OTA failed: {}", e.getMessage());
    }

    // Also try the iov-gateway REST fallback for additional data
    try {
      Map<String, String> headers = new HashMap<>();
      headers.put("uid", uid);
      headers.put("token", token);
      headers.put("Content-Type", "application/json");
      String iovRawResponse =
          Client.sendRequest(
              new java.net.URI(
                  "https://iov-gateway.mgthai.com/api.tbox/v1/charging/chargingPile/charging/info/"
                      + vin),
              null,
              "GET",
              headers);
      if (iovRawResponse != null && !iovRawResponse.isEmpty()) {
        LOGGER.info("Got iov-gateway fallback charging data. Payload: {}", iovRawResponse);

        // Parse and publish individual values
        try {
          ObjectMapper mapper = new ObjectMapper();
          JsonNode root = mapper.readTree(iovRawResponse);
          JsonNode info = root.path("data").path("chargingInfo");

          if (!info.isMissingNode()) {
            if (info.hasNonNull("powerLevelPrc")) {
              publishMqttValue(DRIVETRAIN_SOC, String.valueOf(info.get("powerLevelPrc").asInt()));
            }
            if (info.hasNonNull("chargingCurrent")) {
              publishMqttValue(
                  DRIVETRAIN_CURRENT, String.valueOf(info.get("chargingCurrent").asDouble()));
            }
            if (info.hasNonNull("chargingVoltage")) {
              publishMqttValue(
                  DRIVETRAIN_VOLTAGE, String.valueOf(info.get("chargingVoltage").asDouble()));
            }
            if (info.hasNonNull("fuelRange")) {
              publishMqttValue(DRIVETRAIN_RANGE, String.valueOf(info.get("fuelRange").asInt()));
            }
            // THAI MG FIX: additional fields observed from live charging payload
            if (info.hasNonNull("chargingType")) {
              publishMqttValue(DRIVETRAIN_CHARGING_TYPE, info.get("chargingType").asText());
            }
            if (info.hasNonNull("chargingState")) {
              publishMqttValue(
                  DRIVETRAIN_CHARGING, String.valueOf(info.get("chargingState").asInt()));
            }
            if (info.hasNonNull("chargingGunState")) {
              boolean connected = info.get("chargingGunState").asInt() == 1;
              publishMqttValue(DRIVETRAIN_CHARGER_CONNECTED, String.valueOf(connected));
            }
            if (info.hasNonNull("chargingTimeLevelPrc")) {
              publishMqttValue(
                  DRIVETRAIN_REMAINING_CHARGING_TIME,
                  String.valueOf(info.get("chargingTimeLevelPrc").asInt()));
            }
          }
        } catch (Exception parseEx) {
          LOGGER.warn("Failed to parse iov-gateway fallback JSON: {}", parseEx.getMessage());
        }
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to fetch from iov-gateway fallback: {}", e.getMessage());
    }

    // Return null — the v3.0 OTA_ChrgMangDataResp type is not available from Thai MG.
    // Callers (ABRP, etc.) already handle null gracefully.
    return null;
  }

  private void publishMqttValue(String topicSuffix, String value) throws MqttException {
    MqttMessage msg = new MqttMessage(value.getBytes(StandardCharsets.UTF_8));
    msg.setQos(0);
    msg.setRetained(true);
    client.publish(vehicleState.getMqttVINPrefix() + "/" + topicSuffix, msg);
  }

  public void notifyMessage(SaicMessage message) throws MqttException {
    vehicleState.notifyMessage(message);
  }

  private void sendACCommand(byte command, byte temperature)
      throws URISyntaxException,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          MqttException,
          IOException {
    sendCommand(
        (byte) 6,
        new TreeMap<>(
            Map.of(
                19,
                new byte[] {command},
                20,
                new byte[] {temperature},
                255,
                new byte[] {0, 0, 0, 0})));
  }

  private void sendACBlowingCommand(boolean on)
      throws URISyntaxException,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          MqttException,
          IOException {
    sendCommand(
        (byte) 6,
        new TreeMap<>(
            Map.of(
                19,
                new byte[] {(byte) (on ? 1 : 0)},
                20,
                new byte[] {0},
                22,
                new byte[] {(byte) (on ? 1 : 0)},
                255,
                new byte[] {0, 0, 0, 0})));
  }

  private void verifyPin() throws URISyntaxException, IOException, TimeoutException {
    if (saicPin == null || saicPin.isEmpty()) {
      LOGGER.debug("No SAIC_PIN configured, skipping PIN verification.");
      return;
    }
    net.heberling.ismart.asn1.v1_1.MessageCoder<
            net.heberling.ismart.asn1.v1_1.entity.PINVerificationReq>
        pinCoder =
            new net.heberling.ismart.asn1.v1_1.MessageCoder<>(
                net.heberling.ismart.asn1.v1_1.entity.PINVerificationReq.class);

    net.heberling.ismart.asn1.v1_1.entity.PINVerificationReq req =
        new net.heberling.ismart.asn1.v1_1.entity.PINVerificationReq();
    try {
      req.setPin(saicMqttGateway.hashMD5(saicPin));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new RuntimeException("MD5 not supported", e);
    }

    net.heberling.ismart.asn1.v1_1.Message<net.heberling.ismart.asn1.v1_1.entity.PINVerificationReq>
        pinMessage = pinCoder.initializeMessage(uid, token, vinInfo.getVin(), "313", 513, 1, req);

    String pinRequestMessage = pinCoder.encodeRequest(pinMessage);
    String pinResponseMessage =
        Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mp"), pinRequestMessage);

    net.heberling.ismart.asn1.v1_1.Message<org.bn.coders.IASN1PreparedElement> pinResponse =
        new net.heberling.ismart.asn1.v1_1.MessageCoder<>(org.bn.coders.IASN1PreparedElement.class)
            .decodeResponse(pinResponseMessage);

    if (pinResponse.getBody().getErrorMessage() != null) {
      throw new TimeoutException(
          "PIN Verification failed: "
              + new String(pinResponse.getBody().getErrorMessage(), StandardCharsets.UTF_8));
    }
    LOGGER.info("PIN verification successful.");
  }

  private void sendCommand(byte type, SortedMap<Integer, byte[]> parameter)
      throws URISyntaxException,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          MqttException,
          IOException {
    verifyPin();

    MessageCoder<OTA_RVCReq> otaRvcReqMessageCoder = new MessageCoder<>(OTA_RVCReq.class);

    // we send a command end expect the car to wake up
    vehicleState.notifyCarActivityTime(OffsetDateTime.now(), false);

    OTA_RVCReq req = new OTA_RVCReq();
    req.setRvcReqType(new byte[] {type});
    if (parameter != null && !parameter.isEmpty()) {
      List<RvcReqParam> params = new ArrayList<>();
      req.setRvcParams(params);

      parameter.forEach(
          (key, value) -> {
            RvcReqParam param = new RvcReqParam();
            param.setParamId(key);
            param.setParamValue(value);
            params.add(param);
          });
    }

    net.heberling.ismart.asn1.v2_1.Message<OTA_RVCReq> sendCommandRequest =
        otaRvcReqMessageCoder.initializeMessage(uid, token, vinInfo.getVin(), "510", 513, 1, req);

    String sendCommandRequestMessage = otaRvcReqMessageCoder.encodeRequest(sendCommandRequest);

    String sendCommandResponseMessage =
        Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), sendCommandRequestMessage);

    final MessageCoder<OTA_RVCStatus25857> otaRvcStatus25857MessageCoder =
        new MessageCoder<>(OTA_RVCStatus25857.class);
    net.heberling.ismart.asn1.v2_1.Message<OTA_RVCStatus25857> sendCommandReqestMessage =
        otaRvcStatus25857MessageCoder.decodeResponse(sendCommandResponseMessage);

    // ... use that to request the data again, until we have it
    // TODO: check for real errors (result!=0 and/or errorMessagePresent)
    while (sendCommandReqestMessage.getApplicationData() == null) {
      if (sendCommandReqestMessage.getBody().isErrorMessagePresent()) {
        if (sendCommandReqestMessage.getBody().getResult() == 2) {
          // TODO:
          // getBridgeHandler().relogin();
        }

        // Result 4 means "In Progress" - we should keep polling
        if (sendCommandReqestMessage.getBody().getResult() != 4
            && sendCommandReqestMessage.getBody().getResult() != 0) {
          throw new TimeoutException(
              new String(
                  sendCommandReqestMessage.getBody().getErrorMessage(), StandardCharsets.UTF_8));
        }
      }
      SaicMqttGateway.fillReserved(sendCommandRequest.getReserved());

      if (sendCommandReqestMessage.getBody().getResult() == 0) {
        // we get an eventId back...
        sendCommandRequest.getBody().setEventID(sendCommandReqestMessage.getBody().getEventID());
      } else {
        // try a fresh eventId
        sendCommandRequest.getBody().setEventID(0);
      }

      sendCommandRequestMessage = otaRvcReqMessageCoder.encodeRequest(sendCommandRequest);

      sendCommandResponseMessage =
          Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), sendCommandRequestMessage);

      sendCommandReqestMessage =
          otaRvcStatus25857MessageCoder.decodeResponse(sendCommandResponseMessage);

      try {
        Thread.sleep(3000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new TimeoutException("Interrupted while waiting for command to complete");
      }
    }

    LOGGER.debug(
        "Got SendCommand Response message: {}",
        SaicMqttGateway.toJSON(
            SaicMqttGateway.anonymized(otaRvcStatus25857MessageCoder, sendCommandReqestMessage)));

    // we send a command end expect the car to wake up
    vehicleState.setRefreshMode(FORCE);
  }

  private void sendCharging(boolean state)
      throws URISyntaxException,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          MqttException,
          IOException {
    verifyPin();

    net.heberling.ismart.asn1.v3_0.MessageCoder<OTA_ChrgCtrlReq> otaRvcReqMessageCoder =
        new net.heberling.ismart.asn1.v3_0.MessageCoder<>(OTA_ChrgCtrlReq.class);

    OTA_ChrgCtrlReq req = new OTA_ChrgCtrlReq();
    req.setTboxV2XReq(0);
    req.setTboxEleccLckCtrlReq(0);
    req.setChrgCtrlReq(state ? 1 : 2);

    Message<OTA_ChrgCtrlReq> sendCommandRequest =
        otaRvcReqMessageCoder.initializeMessage(uid, token, vinInfo.getVin(), "516", 768, 7, req);

    String sendCommandRequestMessage = otaRvcReqMessageCoder.encodeRequest(sendCommandRequest);

    String sendCommandResponseMessage =
        Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv30"), sendCommandRequestMessage);

    final net.heberling.ismart.asn1.v3_0.MessageCoder<OTA_ChrgCtrlStsResp>
        otaRvcStatus25857MessageCoder =
            new net.heberling.ismart.asn1.v3_0.MessageCoder<>(OTA_ChrgCtrlStsResp.class);
    net.heberling.ismart.asn1.v3_0.Message<OTA_ChrgCtrlStsResp> sendCommandReqestMessage =
        otaRvcStatus25857MessageCoder.decodeResponse(sendCommandResponseMessage);

    // ... use that to request the data again, until we have it
    // TODO: check for real errors (result!=0 and/or errorMessagePresent)
    while (sendCommandReqestMessage.getApplicationData() == null) {
      if (sendCommandReqestMessage.getBody().isErrorMessagePresent()) {
        if (sendCommandReqestMessage.getBody().getResult() == 2) {
          // TODO:
          // getBridgeHandler().relogin();
        }
        throw new TimeoutException(
            new String(sendCommandReqestMessage.getBody().getErrorMessage()));
      }
      SaicMqttGateway.fillReserved(sendCommandRequest.getReserved());

      if (sendCommandReqestMessage.getBody().getResult() == 0) {
        // we get an eventId back...
        sendCommandRequest.getBody().setEventID(sendCommandReqestMessage.getBody().getEventID());
      } else {
        // try a fresh eventId
        sendCommandRequest.getBody().setEventID(0);
      }

      sendCommandRequestMessage = otaRvcReqMessageCoder.encodeRequest(sendCommandRequest);

      sendCommandResponseMessage =
          Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv30"), sendCommandRequestMessage);

      sendCommandReqestMessage =
          otaRvcStatus25857MessageCoder.decodeResponse(sendCommandResponseMessage);
    }

    LOGGER.debug(
        "Got SendCommand Response message: {}",
        SaicMqttGateway.toJSON(
            SaicMqttGateway.anonymized(otaRvcStatus25857MessageCoder, sendCommandReqestMessage)));

    // we send a command end expect the car to wake up
    vehicleState.setRefreshMode(FORCE);
  }

  public void handleMQTTCommand(String topic, MqttMessage message) throws MqttException {
    try {
      if (message.isRetained()) {
        throw new MqttGatewayException("Message may not be retained");
      }
      switch (topic) {
        case DRIVETRAIN_HV_BATTERY_ACTIVE:
          switch (message.toString().toLowerCase()) {
            case "true":
              vehicleState.setHVBatteryActive(true);
              break;
            case "false":
              vehicleState.setHVBatteryActive(false);
              break;
            default:
              throw new MqttGatewayException("Unsupported payload " + message);
          }
          break;
        case DRIVETRAIN_CHARGING:
          switch (message.toString().toLowerCase()) {
            case "true":
              sendCharging(true);
              break;
            case "false":
              sendCharging(false);
              break;
            default:
              throw new MqttGatewayException("Unsupported payload " + message);
          }
          break;
        case CLIMATE_REMOTE_CLIMATE_STATE:
          switch (message.toString().toLowerCase()) {
            case "off":
              sendACCommand((byte) 0, (byte) 0);
              break;
            case "on":
              sendACCommand(
                  (byte) 2, hvacSettings.mapTempToSaicApi(vehicleState.getRemoteTemperature()));
              break;
            case "front":
              sendACCommand(
                  (byte) 5,
                  (byte) hvacSettings.mapTempToSaicApi(vehicleState.getRemoteTemperature()));
            case "blowingOnly":
              sendACBlowingCommand(true);
              break;
            default:
              throw new MqttGatewayException("Unsupported payload " + message);
          }
          break;
        case DOORS_LOCKED:
          switch (message.toString().toLowerCase()) {
            case "true":
              sendCommand((byte) 0x01, new TreeMap<>(Map.of()));
              break;
            case "false":
              sendCommand(
                  (byte) 0x02,
                  new TreeMap<>(
                      Map.of(
                          4,
                          new byte[] {(byte) 0x00},
                          5,
                          new byte[] {(byte) 0x00},
                          6,
                          new byte[] {(byte) 0x00},
                          7,
                          new byte[] {(byte) 0x03},
                          255,
                          new byte[] {0x00, 0x00, 0x00, 0x00})));
              break;
            default:
              throw new MqttGatewayException("Unsupported payload " + message);
          }
          break;
        default:
          vehicleState.configure(topic, message);
      }
      MqttMessage msg = new MqttMessage("Success".getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(false);
      client.publish(vehicleState.getMqttVINPrefix() + "/" + topic + "/result", msg);

    } catch (URISyntaxException
        | ExecutionException
        | InterruptedException
        | TimeoutException
        | IOException
        | MqttGatewayException e) {
      LOGGER.error("Command {} failed with {}.", topic, message, e);
      MqttMessage msg =
          new MqttMessage(("Command failed. " + e.getMessage()).getBytes(StandardCharsets.UTF_8));
      msg.setQos(0);
      msg.setRetained(false);
      client.publish(vehicleState.getMqttVINPrefix() + "/" + topic + "/result", msg);
    }
  }
}
