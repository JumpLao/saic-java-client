# Thai MG iSmart Server Compatibility Fix

## Overview

This documents the fix required to make `saic-java-client` work with the **Thai MG iSmart server** (`iov-tap.mgthai.com`). Without this fix, the client throws `Value of '... VinInfo.brandName' out of bounds` and similar errors when decoding login responses.

## Thai Server Configuration

| Setting | Value |
|---------|-------|
| Endpoint | `https://iov-tap.mgthai.com` |
| v1.1 endpoint | `https://iov-tap.mgthai.com/TAP.Web/ota.mp` |
| v3.0 endpoint | `https://iov-tap.mgthai.com/TAP.Web/ota.mpv30` |
| Username format | Phone number padded to 50 chars (e.g. `00000000000000000000000000000000000000000123456789`) |
| Reference | [SAIC-iSmart-API Discussion #8](https://github.com/orgs/SAIC-iSmart-API/discussions/8) |

## Root Cause

The `v1_1/ApplicationData.asn1` schema includes a `languageType LanguageType OPTIONAL` field in `MP_UserLoggingInResp` that the **Thai server does not send**.

### Why This Causes Errors

ASN.1 PER (Packed Encoding Rules) encoding is **bit-level compact**:

1. Each `OPTIONAL` field in a `SEQUENCE` consumes **1 presence bit** in the encoded bitstream header
2. The decoder reads these presence bits to know which optional fields follow
3. If the schema declares an OPTIONAL field that the server doesn't expect, the decoder reads **one extra bit**, shifting all subsequent field positions by 1 bit
4. This 1-bit misalignment corrupts the decoding of every field that follows, causing them to appear "out of bounds"

**Important**: You cannot fix PER misalignment errors by increasing field size constraints. The constraints affect value validation, not bitstream alignment. Only the schema structure (number and order of fields) determines alignment.

## Fix Applied

### `ASN.1 schema/v1_1/ApplicationData.asn1`

Remove `languageType LanguageType OPTIONAL` from `MP_UserLoggingInResp`:

```diff
 MP_UserLoggingInResp ::= SEQUENCE
 {
   token IA5String(SIZE(40)) OPTIONAL,
   refreshToken IA5String(SIZE(40)) OPTIONAL,
   tokenExpiration Timestamp OPTIONAL,
   vinList SEQUENCE SIZE(1..256) OF VinInfo OPTIONAL,
   userPhoto IA5String(SIZE(1..128)) OPTIONAL,
-  userName IA5String(SIZE(8..12)),
-  languageType LanguageType OPTIONAL
+  userName IA5String(SIZE(8..12))
 }
```

### `GetData.java` (for testing)

Change endpoint URLs from EU to Thai:

```diff
-sendRequest(URI.create("https://tap-eu.soimt.com/TAP.Web/ota.mp"), ...)
+sendRequest(URI.create("https://iov-tap.mgthai.com/TAP.Web/ota.mp"), ...)

-URI.create("https://tap-eu.soimt.com/TAP.Web/ota.mpv30")
+URI.create("https://iov-tap.mgthai.com/TAP.Web/ota.mpv30")
```

## Build & Test

```bash
# Rebuild all modules (regenerates Java classes from ASN.1 schemas)
./mvnw clean install -DskipTests -Dspotless.check.skip=true

# Test login (requires .env with SAIC_USER and SAIC_PASSWORD)
cd saic-java-api-cli
export $(grep -v '^#' ../.env | xargs)
../mvnw exec:java -Dexec.mainClass="net.heberling.ismart.cli.GetData" \
  -Dexec.args="$SAIC_USER $SAIC_PASSWORD" -Dspotless.check.skip=true
```

## Verified Result

Successfully decoded login response from Thai server:

| Field | Value |
|-------|-------|
| brandName | MG |
| modelName | MG ZS EV |
| colorName | Copenhagen Blue |
| modelYear | 2019 |
| token | ✅ Received |
| VIN | ✅ Decoded |

## References

- [GitHub Issue #44](https://github.com/SAIC-iSmart-API/saic-java-client/issues/44)
- [PR #47](https://github.com/SAIC-iSmart-API/saic-java-client/pull/47)
- [Regional endpoints discussion](https://github.com/orgs/SAIC-iSmart-API/discussions/8)
