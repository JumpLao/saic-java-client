# MG Thai API Integration Notes

This document summarizes the discoveries made while integrating the `saic-java-mqtt-gateway` with the MG Thai backend (`iov-tap.mgthai.com`).

## 1. Authentication (Login)
- **Endpoint:** `https://iov-tap.mgthai.com/TAP.Web/ota.mp`
- **Protocol Version:** The login endpoint requires `ApplicationDataProtocolVersion` to be `513`. (The EU backend might use this too, but for Thailand, 513 is mandatory).
- **Username Formatting (`SAIC_USER`):** 
  - The Java library automatically pads the username to a fixed length and prepends a `#` symbol (e.g., `000000000000000000000000000000000000000#087412XXXX`).
  - **CRITICAL:** Do NOT provide a pre-padded username in your `.env` or config (i.e., do not add leading zeroes yourself). If the `SAIC_USER` string is too long (e.g., exactly 50 characters), the Java code's substring logic will omit the required `#` delimiter, and the login will fail with `Result: 702`. Just use your raw username (e.g., `087412XXXX`).
- **Password (`SAIC_PASSWORD`):**
  - The password is sent **plaintext** in the ASN.1 structure, bound by the IA5String(SIZE(6..30)) constraint.
  - Do not hash the password (e.g., MD5 or SHA-256) before passing it to the login request.

## 2. Vehicle State (`vehStatusReqType: 2`)
- **Endpoint:** `https://iov-tap.mgthai.com/TAP.Web/ota.mpv20`
- **Application ID:** `511`
- **Protocol Version:** **`513`** (translates to v2.1 or 0x0201 in hex).
  - *Note:* The gateway originally used `25857` (0x6501), which is rejected by the Thai backend.
- **Request/Response Flow:**
  1. Send an `OTA_RVMVehicleStatusReq` (vehStatusReqType: 2) with protocol `513`.
  2. The server responds with `ApplicationDataLength = 0` but provides a valid `eventID`.
  3. The client updates the request's `eventID` to match the returned ID, regenerates the 16 reserved bytes in the header, and polls the same endpoint (e.g., every 3 seconds).
  4. The server eventually responds with the populated `OTA_RVMVehicleStatusResp25857` (standard v2.0/v2.1 structure, length > 0).

## 3. Java 17 TLS Issues
- The SAIC endpoints might have expired SSL certificates or strictly require old TLS versions (TLSv1.0 or TLSv1.1) which are completely disabled by default in Java 17.
- To test the API natively using `curl` or Java without the proper certificates/TLS versions enabled, you will encounter `SSL routines:ssl_choose_client_version:unsupported protocol` or certificate expired errors.
- **Workaround:** For local testing with `mvn exec:java`, a custom `java.security` properties file must be supplied to re-enable TLSv1 (`-Djava.security.properties=/path/to/custom.java.security` where `jdk.tls.disabledAlgorithms` is overridden).
