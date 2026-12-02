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
import java.util.concurrent.atomic.AtomicInteger;
import net.heberling.ismart.Client;
import net.heberling.ismart.abrp.ABRP;
import net.heberling.ismart.asn1.v1_1.entity.VinInfo;
import net.heberling.ismart.asn1.v2_1.MessageCoder;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVCReq;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVCStatus25857;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusReq;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusResp25857;
import net.heberling.ismart.asn1.v2_1.entity.RvcReqParam;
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
  private final MgThaiAppApiClient mgThaiAppApiClient;
  private final Object otaLock = new Object();
  private final AtomicInteger activeCommandCount = new AtomicInteger(0);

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
    this.mgThaiAppApiClient =
        (saicUri.getHost() != null
                && saicUri.getHost().contains("mgthai.com")
                && saicMqttGateway.getSaicUser() != null
                && saicMqttGateway.getSaicPassword() != null)
            ? new MgThaiAppApiClient(
                saicMqttGateway.getSaicUser(), saicMqttGateway.getSaicPassword())
            : null;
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
      if (vehicleState.isComplete()
          && activeCommandCount.get() == 0
          && vehicleState.shouldRefresh()) {

        try {
          OTA_RVMVehicleStatusResp25857 vehicleStatus = null;
          OTA_ChrgMangDataResp chargeStatus;
          JsonNode cachedStatus = null;
          synchronized (otaLock) {
            if (activeCommandCount.get() > 0) {
              continue;
            }
            // Disabled legacy OTA_RVMVehicleStatusReq (/TAP.Web/ota.mpv20) for periodic refresh;
            // use gateway-mg-th /vehicle/status (live) while driving, or /vehicle/status/cache
            // when parked, plus iov-gateway charging API.
            if (mgThaiAppApiClient != null) {
              try {
                if (vehicleState.isEngineRunning() || vehicleState.consumeForceLiveRefresh()) {
                  cachedStatus = mgThaiAppApiClient.getVehicleStatusLive(vinInfo.getVin());
                }
                if (cachedStatus == null) {
                  cachedStatus = mgThaiAppApiClient.getVehicleStatusCached(vinInfo.getVin());
                }
                if (cachedStatus != null) {
                  vehicleState.handleCachedVehicleStatus(cachedStatus);
                }
              } catch (Exception e) {
                LOGGER.warn("gateway-mg-th vehicle status update failed: {}", e.getMessage());
              }
            }
            chargeStatus = updateChargeStatus(uid, token, vinInfo.getVin());
          }
          if (chargeStatus == null && cachedStatus == null) {
            throw new MqttGatewayException("REST API vehicle and charge status updates failed");
          }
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
          vehicleState.markSuccessfulRefresh();

        } catch (MqttGatewayException e) {
          LOGGER.warn(e.getMessage());
          vehicleState.markRefreshFailed();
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

    // DISABLED: User observed iov-tap failing and resulting in bouncy UI updates.
    // Bypassing directly to iov-gateway fallback instead.

    // Also try the iov-gateway REST fallback for additional data
    boolean iovSuccess = false;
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
          if (root.has("code") && root.get("code").asInt() != 0) {
            LOGGER.warn(
                "iov-gateway REST API returned error code {}: {}",
                root.get("code").asInt(),
                root.path("message").asText());
          }
          JsonNode info = root.path("data").path("chargingInfo");

          if (!info.isMissingNode()) {
            if (info.hasNonNull("powerLevelPrc") && info.get("powerLevelPrc").asInt() > 0) {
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
            if (info.hasNonNull("fuelRange") && info.get("fuelRange").asInt() > 0) {
              publishMqttValue(DRIVETRAIN_RANGE, String.valueOf(info.get("fuelRange").asInt()));
            }
            boolean isChargingFromFallback = false;
            boolean gunConnected = false;
            if (info.hasNonNull("chargingType")) {
              publishMqttValue(DRIVETRAIN_CHARGING_TYPE, info.get("chargingType").asText());
            }
            if (info.hasNonNull("chargingGunState")) {
              gunConnected = info.get("chargingGunState").asInt() == 1;
              publishMqttValue(DRIVETRAIN_CHARGER_CONNECTED, String.valueOf(gunConnected));
            }
            if (info.hasNonNull("chargingState")) {
              int cState = info.get("chargingState").asInt();
              publishMqttValue(DRIVETRAIN_CHARGING, String.valueOf(cState));
              // Only treat as charging when the charger gun is actually connected
              if (gunConnected
                  && (cState == 1 || cState == 2 || cState == 3 || cState == 6 || cState == 7)) {
                isChargingFromFallback = true;
              }
            }
            if (info.hasNonNull("chargingTimeLevelPrc")) {
              publishMqttValue(
                  DRIVETRAIN_REMAINING_CHARGING_TIME,
                  String.valueOf(info.get("chargingTimeLevelPrc").asInt()));
            }
            if (gunConnected && info.hasNonNull("chargingCurrent")) {
              // Driving draws positive current while gun is disconnected; only count when plugged
              // in
              if (Math.abs(info.get("chargingCurrent").asDouble()) > 0.5) {
                isChargingFromFallback = true;
              }
            }
            vehicleState.updateChargingState(isChargingFromFallback);
            iovSuccess = true;
          }
        } catch (Exception parseEx) {
          LOGGER.warn("Failed to parse iov-gateway fallback JSON: {}", parseEx.getMessage());
        }
      }
    } catch (Exception e) {
      LOGGER.warn("Failed to fetch from iov-gateway fallback: {}", e.getMessage());
    }

    // Return a real object if iov-gateway succeeded to avoid triggering
    // updateFallbackChargeStateData loop
    if (iovSuccess) {
      return new OTA_ChrgMangDataResp();
    }
    // Return null — the v3.0 OTA_ChrgMangDataResp type is not available from Thai
    // MG.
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
    activeCommandCount.incrementAndGet();
    try {
      synchronized (otaLock) {
        sendCommandLocked(type, parameter);
      }
    } finally {
      activeCommandCount.decrementAndGet();
    }
  }

  private void sendCommandLocked(byte type, SortedMap<Integer, byte[]> parameter)
      throws URISyntaxException,
          ExecutionException,
          InterruptedException,
          TimeoutException,
          MqttException,
          IOException {
    if (mgThaiAppApiClient != null) {
      JsonNode resultData = null;
      IOException commandError = null;
      try {
        resultData = mgThaiAppApiClient.sendVehicleControl(vinInfo.getVin(), type, parameter);
      } catch (IOException e) {
        commandError = e;
      }

      if (resultData != null && resultData.hasNonNull("basicVehicleStatus")) {
        vehicleState.handleCachedVehicleStatus(resultData);
        return;
      }

      // If /vehicle/control didn't return basicVehicleStatus (e.g. code 6 / timeout),
      // query live /vehicle/status once to verify and sync actual vehicle state.
      try {
        Thread.sleep(2000);
        JsonNode liveStatus = mgThaiAppApiClient.getVehicleStatusLive(vinInfo.getVin());
        if (liveStatus != null) {
          vehicleState.handleCachedVehicleStatus(liveStatus);
        }
      } catch (Exception liveEx) {
        LOGGER.warn("Post-command live vehicle status check failed: {}", liveEx.getMessage());
      }

      if (commandError != null) {
        throw commandError;
      }
      return;
    }

    verifyPin();

    MessageCoder<OTA_RVCReq> otaRvcReqMessageCoder = new MessageCoder<>(OTA_RVCReq.class);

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

    try {
      String sendCommandResponseMessage =
          Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), sendCommandRequestMessage);

      final MessageCoder<OTA_RVCStatus25857> otaRvcStatus25857MessageCoder =
          new MessageCoder<>(OTA_RVCStatus25857.class);
      net.heberling.ismart.asn1.v2_1.Message<OTA_RVCStatus25857> sendCommandReqestMessage =
          otaRvcStatus25857MessageCoder.decodeResponse(sendCommandResponseMessage);

      // ... use that to request the data again, until we have it
      int attempts = 0;
      final int maxAttempts = 20;
      while (sendCommandReqestMessage.getApplicationData() == null) {
        int result = sendCommandReqestMessage.getBody().getResult();

        if (sendCommandReqestMessage.getBody().isErrorMessagePresent()) {
          if (result == 2) {
            // TODO:
            // getBridgeHandler().relogin();
          }

          // Result 4 means "In Progress" - we should keep polling with the existing eventId
          if (result != 4 && result != 0) {
            throw new MqttGatewayException(
                new String(
                    sendCommandReqestMessage.getBody().getErrorMessage(), StandardCharsets.UTF_8));
          }
        } else if (result != 4 && result != 0) {
          throw new MqttGatewayException("Command failed with SAIC API result code: " + result);
        }

        if (++attempts > maxAttempts) {
          throw new TimeoutException(
              "Timed out waiting for command completion after " + maxAttempts + " attempts");
        }

        try {
          Thread.sleep(3000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new TimeoutException("Interrupted while waiting for command to complete");
        }

        SaicMqttGateway.fillReserved(sendCommandRequest.getReserved());

        // Keep the existing eventId while polling; only update it when the response provides a
        // non-zero one.
        // Never reset eventId to 0 during polling, as eventId=0 initiates a brand new command.
        int responseEventId = sendCommandReqestMessage.getBody().getEventID();
        if (responseEventId != 0) {
          sendCommandRequest.getBody().setEventID(responseEventId);
        } else if (sendCommandRequest.getBody().getEventID() == 0) {
          throw new MqttGatewayException(
              "SAIC API did not return a valid eventID for polling (result=" + result + ")");
        }

        sendCommandRequestMessage = otaRvcReqMessageCoder.encodeRequest(sendCommandRequest);

        sendCommandResponseMessage =
            Client.sendRequest(saicUri.resolve("/TAP.Web/ota.mpv20"), sendCommandRequestMessage);

        sendCommandReqestMessage =
            otaRvcStatus25857MessageCoder.decodeResponse(sendCommandResponseMessage);
      }

      LOGGER.debug(
          "Got SendCommand Response message: {}",
          SaicMqttGateway.toJSON(
              SaicMqttGateway.anonymized(otaRvcStatus25857MessageCoder, sendCommandReqestMessage)));
    } finally {
      // Always refresh vehicle state after a command is sent (even if polling failed with
      // result=6), because the initial request may have already changed the car's state.
      OffsetDateTime now = OffsetDateTime.now();
      vehicleState.notifyCommandTime(now);
      vehicleState.notifyCarActivityTime(now, false);
      vehicleState.setRefreshMode(FORCE);
    }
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

    // we sent a command and expect the car to wake up; notify after completion so refresh doesn't
    // collide
    OffsetDateTime now = OffsetDateTime.now();
    vehicleState.notifyCommandTime(now);
    vehicleState.notifyCarActivityTime(now, false);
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
              sendACCommand((byte) 3, (byte) 0);
              break;
            case "front":
              sendACCommand(
                  (byte) 5,
                  (byte) hvacSettings.mapTempToSaicApi(vehicleState.getRemoteTemperature()));
              break;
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
              sendCommand((byte) 0x01, new TreeMap<>());
              break;
            case "false":
              SortedMap<Integer, byte[]> parameters = new TreeMap<>();
              parameters.put(4, new byte[] {(byte) 0x00});
              parameters.put(5, new byte[] {(byte) 0x00});
              parameters.put(6, new byte[] {(byte) 0x00});
              parameters.put(7, new byte[] {(byte) 0x03});
              parameters.put(255, new byte[] {0x00, 0x00, 0x00, 0x00});
              sendCommand((byte) 0x02, parameters);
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
