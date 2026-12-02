package net.heberling.ismart.mqtt;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lightweight client for the MG Thailand /api.app/v1/ REST gateway (gateway-mg-th.soimt.com)
 * supporting OAuth2 login (Base64 password) and non-waking /vehicle/status/cache queries.
 */
class MgThaiAppApiClient {

  private static final Logger LOGGER = LoggerFactory.getLogger(MgThaiAppApiClient.class);
  private static final String BASE_URI = "https://gateway-mg-th.soimt.com/api.app/v1/";
  private static final String TENANT_ID = "459771";
  private static final String REGION = "th";
  private static final String DEVICE_APP_ID = "com.saicmotor.ismartthai";
  private static final String BASIC_AUTH = "Basic c3dvcmQ6c3dvcmRfc2VjcmV0";
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final String username;
  private final String password;
  private final HttpClient httpClient;

  private String accessToken;
  private Instant tokenExpiresAt = Instant.EPOCH;

  MgThaiAppApiClient(String username, String password) {
    this.username = username;
    this.password = password;
    this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
  }

  synchronized JsonNode getVehicleStatusCached(String vin)
      throws IOException, InterruptedException {
    ensureLoggedIn();
    String vinHash = sha256Hex(vin);
    String pathWithQuery = "vehicle/status/cache?vin=" + vinHash + "&vehStatusReqType=2";
    JsonNode root = sendSignedRequest("GET", pathWithQuery, null, null, true);

    // Retry once on auth failure
    if (root.has("code") && (root.get("code").asInt() == 401 || root.get("code").asInt() == 2)) {
      LOGGER.info("MG Thailand app API token expired or invalid, re-authenticating...");
      accessToken = null;
      ensureLoggedIn();
      root = sendSignedRequest("GET", pathWithQuery, null, null, true);
    }

    if (root.has("code") && root.get("code").asInt() != 0) {
      LOGGER.warn(
          "gateway-mg-th /vehicle/status/cache returned code {}: {}",
          root.get("code").asInt(),
          root.path("message").asText());
      return null;
    }
    return root.path("data");
  }

  synchronized JsonNode getVehicleStatusLive(String vin) throws IOException, InterruptedException {
    ensureLoggedIn();
    String vinHash = sha256Hex(vin);
    String pathWithQuery = "vehicle/status?vin=" + vinHash + "&vehStatusReqType=2";
    String eventId = "0";
    Instant deadline = Instant.now().plusSeconds(25);
    boolean retriedAuth = false;

    while (true) {
      ApiResponse resp =
          sendSignedRequestWithHeaders("GET", pathWithQuery, null, null, true, eventId);
      JsonNode root = resp.body;
      int code = root.path("code").asInt(-1);

      if (!retriedAuth
          && (code == 401 || code == 403 || resp.statusCode == 401 || resp.statusCode == 403)) {
        LOGGER.info("MG Thailand app API token expired during live status, re-authenticating...");
        accessToken = null;
        ensureLoggedIn();
        retriedAuth = true;
        eventId = "0";
        continue;
      }

      if (code == 2 || code == 3 || code == 7) {
        LOGGER.warn(
            "gateway-mg-th /vehicle/status failed (code {}): {}",
            code,
            root.path("message").asText(root.toString()));
        return null;
      }

      boolean hasData = root.hasNonNull("data") && !root.get("data").isEmpty();
      if (resp.eventId != null && !resp.eventId.isEmpty() && !hasData) {
        eventId = resp.eventId;
      } else if (code != 0) {
        if ("0".equals(eventId) || Instant.now().isAfter(deadline)) {
          LOGGER.warn(
              "gateway-mg-th /vehicle/status failed (code {}): {}",
              code,
              root.path("message").asText(root.toString()));
          return null;
        }
      } else if (hasData) {
        return root.get("data");
      }

      if (Instant.now().isAfter(deadline)) {
        LOGGER.warn("gateway-mg-th /vehicle/status timed out waiting for response");
        return null;
      }
      Thread.sleep(2000);
    }
  }

  synchronized JsonNode sendVehicleControl(String vin, byte type, Map<Integer, byte[]> params)
      throws IOException, InterruptedException {
    ensureLoggedIn();
    Map<String, Object> payload = new LinkedHashMap<>();
    payload.put("vin", sha256Hex(vin));
    payload.put("rvcReqType", String.valueOf(type & 0xFF));
    if (params != null && !params.isEmpty()) {
      List<Map<String, Object>> rvcParams = new ArrayList<>();
      for (Map.Entry<Integer, byte[]> entry : params.entrySet()) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("paramId", entry.getKey());
        item.put("paramValue", Base64.getEncoder().encodeToString(entry.getValue()));
        rvcParams.add(item);
      }
      payload.put("rvcParams", rvcParams);
    }
    String jsonBody = MAPPER.writeValueAsString(payload);

    String eventId = "0";
    Instant deadline = Instant.now().plusSeconds(30);
    boolean retriedAuth = false;

    while (true) {
      ApiResponse resp =
          sendSignedRequestWithHeaders(
              "POST", "vehicle/control", "application/json", jsonBody, true, eventId);
      JsonNode root = resp.body;
      int code = root.path("code").asInt(-1);

      if (!retriedAuth
          && (code == 401 || code == 403 || resp.statusCode == 401 || resp.statusCode == 403)) {
        LOGGER.info("MG Thailand app API token expired during command, re-authenticating...");
        accessToken = null;
        ensureLoggedIn();
        retriedAuth = true;
        eventId = "0";
        continue;
      }

      if (code == 2 || code == 3 || code == 7) {
        throw new IOException(
            "gateway-mg-th /vehicle/control failed (code "
                + code
                + "): "
                + root.path("message").asText(root.toString()));
      }

      boolean hasData = root.hasNonNull("data") && !root.get("data").isEmpty();
      if (resp.eventId != null && !resp.eventId.isEmpty() && !hasData) {
        LOGGER.info(
            "gateway-mg-th /vehicle/control polling with event-id={} (code={})",
            resp.eventId,
            code);
        eventId = resp.eventId;
      } else if (code != 0) {
        if (!"0".equals(eventId) && !Instant.now().isAfter(deadline)) {
          LOGGER.info(
              "gateway-mg-th /vehicle/control retrying event-id={} after code={}", eventId, code);
        } else {
          throw new IOException(
              "gateway-mg-th /vehicle/control failed (code "
                  + code
                  + "): "
                  + root.path("message").asText(root.toString()));
        }
      } else if (hasData) {
        JsonNode data = root.get("data");
        if (data.hasNonNull("failureType") && data.get("failureType").asInt() != 0) {
          throw new IOException(
              "gateway-mg-th /vehicle/control failureType=" + data.get("failureType").asInt());
        }
        return data;
      }

      if (Instant.now().isAfter(deadline)) {
        throw new IOException("gateway-mg-th /vehicle/control timed out waiting for response");
      }
      Thread.sleep(1500);
    }
  }

  private void ensureLoggedIn() throws IOException, InterruptedException {
    if (accessToken != null && Instant.now().isBefore(tokenExpiresAt.minusSeconds(60))) {
      return;
    }

    long tsSec = Instant.now().getEpochSecond();
    String firebaseDeviceId = "simulator*********************************************" + tsSec;
    String encodedPassword =
        Base64.getEncoder().encodeToString(password.getBytes(StandardCharsets.UTF_8));

    Map<String, String> form = new LinkedHashMap<>();
    form.put("grant_type", "password");
    form.put("username", username);
    form.put("password", encodedPassword);
    form.put("scope", "all");
    form.put("deviceId", firebaseDeviceId + "###" + DEVICE_APP_ID);
    form.put("deviceType", "0");
    form.put("language", "TH");
    form.put("loginType", "1");
    form.put("countryCode", "66");

    String formBody =
        form.entrySet().stream()
            .map(
                e ->
                    URLEncoder.encode(e.getKey(), StandardCharsets.UTF_8)
                        + "="
                        + URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8))
            .collect(Collectors.joining("&"));

    JsonNode root =
        sendSignedRequest(
            "POST", "oauth/token", "application/x-www-form-urlencoded", formBody, false);

    JsonNode tokenData = root.has("data") && root.get("data").isObject() ? root.get("data") : root;
    if (tokenData.hasNonNull("access_token")) {
      this.accessToken = tokenData.get("access_token").asText();
      long expiresIn = tokenData.path("expires_in").asLong(3599L);
      this.tokenExpiresAt = Instant.now().plusSeconds(expiresIn);
      LOGGER.info("Logged in to gateway-mg-th.soimt.com (expires in {}s)", expiresIn);
    } else {
      throw new IOException("Failed to login to gateway-mg-th.soimt.com: " + root.toString());
    }
  }

  private JsonNode sendSignedRequest(
      String method, String relativePath, String contentType, String body, boolean includeAuthToken)
      throws IOException, InterruptedException {
    return sendSignedRequestWithHeaders(
            method, relativePath, contentType, body, includeAuthToken, null)
        .body;
  }

  private ApiResponse sendSignedRequestWithHeaders(
      String method,
      String relativePath,
      String contentType,
      String body,
      boolean includeAuthToken,
      String eventId)
      throws IOException, InterruptedException {
    String currentTs = String.valueOf(System.currentTimeMillis());
    String requestPath = "/" + relativePath;
    String userToken = includeAuthToken && accessToken != null ? accessToken : "";
    String effectiveContentType = contentType != null ? contentType : "application/json";
    String trimmedBody = body != null ? body.trim() : "";

    String encryptedBody = "";
    if (!trimmedBody.isEmpty()) {
      String keyHex =
          md5Hex(
              md5Hex(requestPath + TENANT_ID + userToken + "app")
                  + currentTs
                  + "1"
                  + effectiveContentType);
      String ivHex = md5Hex(currentTs);
      encryptedBody = encryptAesCbc(trimmedBody, keyHex, ivHex);
    }

    String verificationString =
        computeVerificationString(
            requestPath, currentTs, effectiveContentType, trimmedBody, userToken);

    HttpRequest.Builder reqBuilder =
        HttpRequest.newBuilder()
            .uri(URI.create(BASE_URI + relativePath))
            .timeout(Duration.ofSeconds(15))
            .header("User-Agent", "Europe/2.1.0 (iPad; iOS 18.5; Scale/2.00)")
            .header("Content-Type", effectiveContentType + ";charset=utf-8")
            .header("Accept", "application/json")
            .header("Accept-Encoding", "gzip")
            .header("REGION", REGION)
            .header("APP-SEND-DATE", currentTs)
            .header("APP-CONTENT-ENCRYPTED", "1")
            .header("tenant-id", TENANT_ID)
            .header("User-Type", "app")
            .header("APP-LANGUAGE-TYPE", "th")
            .header("APP-VERIFICATION-STRING", verificationString)
            .header("ORIGINAL-CONTENT-TYPE", effectiveContentType);

    if (!includeAuthToken) {
      reqBuilder.header("Authorization", BASIC_AUTH);
    }
    if (!userToken.isEmpty()) {
      reqBuilder.header("blade-auth", userToken);
    }
    if (eventId != null) {
      reqBuilder.header("event-id", eventId);
    }

    if ("POST".equals(method)) {
      reqBuilder.POST(HttpRequest.BodyPublishers.ofString(encryptedBody, StandardCharsets.UTF_8));
    } else {
      reqBuilder.GET();
    }

    HttpResponse<byte[]> resp =
        httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofByteArray());

    byte[] rawBytes = resp.body();
    if ("gzip".equalsIgnoreCase(resp.headers().firstValue("Content-Encoding").orElse(""))) {
      rawBytes = gunzip(rawBytes);
    }
    String respText = new String(rawBytes, StandardCharsets.UTF_8).trim();

    String respSendDate = resp.headers().firstValue("app-send-date").orElse(null);
    String respOrigContentType = resp.headers().firstValue("original-content-type").orElse(null);
    if (!respText.isEmpty() && respSendDate != null && respOrigContentType != null) {
      String keyHex = md5Hex(respSendDate + "1" + respOrigContentType);
      String ivHex = md5Hex(respSendDate);
      respText = decryptAesCbc(respText, keyHex, ivHex);
    }

    if (respText.isEmpty()) {
      throw new IOException("Empty response from gateway-mg-th (HTTP " + resp.statusCode() + ")");
    }
    String respEventId = resp.headers().firstValue("event-id").orElse(null);
    return new ApiResponse(resp.statusCode(), respEventId, MAPPER.readTree(respText));
  }

  private static final class ApiResponse {
    final int statusCode;
    final String eventId;
    final JsonNode body;

    ApiResponse(int statusCode, String eventId, JsonNode body) {
      this.statusCode = statusCode;
      this.eventId = eventId;
      this.body = body;
    }
  }

  private static String computeVerificationString(
      String requestPath,
      String currentTs,
      String contentType,
      String requestContent,
      String userToken) {
    try {
      String originKeyPartOne = requestPath + TENANT_ID + userToken + "app";
      String encryptKeyPartOne = md5Hex(originKeyPartOne);
      String encryptKey = md5Hex(encryptKeyPartOne + currentTs + "1" + contentType);
      String encryptIv = md5Hex(currentTs);
      String encryptReq =
          requestContent.isEmpty() ? "" : encryptAesCbc(requestContent, encryptKey, encryptIv);
      String hmacValue =
          requestPath + TENANT_ID + userToken + "app" + currentTs + "1" + contentType + encryptReq;
      String hmacKey = md5Hex(encryptKey + currentTs);

      Mac mac = Mac.getInstance("HmacSHA256");
      mac.init(new SecretKeySpec(hmacKey.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
      return bytesToHex(mac.doFinal(hmacValue.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception e) {
      throw new IllegalStateException("Failed to compute APP-VERIFICATION-STRING", e);
    }
  }

  private static String encryptAesCbc(String content, String keyHex, String ivHex) {
    try {
      Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
      cipher.init(
          Cipher.ENCRYPT_MODE,
          new SecretKeySpec(hexToBytes(keyHex), "AES"),
          new IvParameterSpec(hexToBytes(ivHex)));
      byte[] encrypted = cipher.doFinal(content.getBytes(StandardCharsets.UTF_8));
      return bytesToHex(encrypted);
    } catch (Exception e) {
      throw new IllegalStateException("AES encryption failed", e);
    }
  }

  private static String decryptAesCbc(String cipherHex, String keyHex, String ivHex) {
    try {
      Cipher cipher = Cipher.getInstance("AES/CBC/PKCS5Padding");
      cipher.init(
          Cipher.DECRYPT_MODE,
          new SecretKeySpec(hexToBytes(keyHex), "AES"),
          new IvParameterSpec(hexToBytes(ivHex)));
      byte[] decrypted = cipher.doFinal(hexToBytes(cipherHex));
      return new String(decrypted, StandardCharsets.UTF_8);
    } catch (Exception e) {
      throw new IllegalStateException("AES decryption failed", e);
    }
  }

  private static String md5Hex(String input) {
    return digestHex("MD5", input);
  }

  private static String sha256Hex(String input) {
    return digestHex("SHA-256", input);
  }

  private static String digestHex(String algorithm, String input) {
    try {
      MessageDigest md = MessageDigest.getInstance(algorithm);
      return bytesToHex(md.digest(input.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception e) {
      throw new IllegalStateException(algorithm + " failed", e);
    }
  }

  private static String bytesToHex(byte[] bytes) {
    StringBuilder sb = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      sb.append(String.format("%02x", b));
    }
    return sb.toString();
  }

  private static byte[] hexToBytes(String hex) {
    int len = hex.length();
    byte[] out = new byte[len / 2];
    for (int i = 0; i < len; i += 2) {
      out[i / 2] =
          (byte)
              ((Character.digit(hex.charAt(i), 16) << 4) + Character.digit(hex.charAt(i + 1), 16));
    }
    return out;
  }

  private static byte[] gunzip(byte[] compressed) throws IOException {
    try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(compressed));
        ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      byte[] buffer = new byte[4096];
      int n;
      while ((n = gis.read(buffer)) != -1) {
        out.write(buffer, 0, n);
      }
      return out.toByteArray();
    }
  }
}
