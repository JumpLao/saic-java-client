# Static Analysis Result: MG iSMART API

Yes, we can absolutely use **JADX** to statically analyze the APK and find out exactly what APIs the app is calling, as well as the request and response data models! 

I ran JADX to decompile the `MG iSMART_3.4.4_APKPure.apk` you provided and searched for the URLs you mentioned. Here is what I found regarding the `iov-gateway.mgthai.com/api.tbox/v1/charging/...` endpoints.

## 1. Base URLs Found

In the decompiled code (`com.saic.roewe.v1.config.Config`), there are several endpoints defined for different environments:

```java
public static String ZS11E_BASE_URL = null;

// Local / Testing?
ZS11E_BASE_URL = "http://36.152.36.5:9100/api.tbox/v1/charging/";
ZS11E_BASE_URL = "http://36.152.36.6:9100/api.tbox/v1/charging/";

// UAT / Staging
ZS11E_BASE_URL = "https://tiov-gateway.mgthai.com/api.tbox/v1/charging/";

// Production Thailand 
ZS11E_BASE_URL = "https://iov-gateway.mgthai.com/api.tbox/v1/charging/";
```

These are used to configure **Retrofit** (`com.saic.cmp.protocol.RetrofitHelper2`), which is the standard HTTP client library used in Android.

---

## 2. API Endpoints for Charging

The API endpoints are defined in a Retrofit interface called [ChargingService](file:///workspace/out-jadx/sources/com/saic/cmp/protocol/ChargingService.java#16-41) (`com.saic.cmp.protocol.ChargingService`). Here are the key methods defined there:

```java
public interface ChargingService {
    @GET("chargingPile/charging/info/{vin}")
    Observable<BaseBean<ChargingInfo>> getChargingInfo(@Path("vin") String str);

    @GET("chargingPile/list")
    Observable<BaseBean<PileListInfo>> getChargingPersonalPile();

    @GET("chargingPile/charging/fast/{vin}")
    Observable<BaseBean<ChargingCount>> getChargingTime(@Path("vin") String str);

    @POST(ChargingPileActivity.CHARGING_FLAG) // "chargingPile/charging" likely
    Observable<BaseBean<PileListInfo>> addPersonalPile(@Body RequestParam requestParam);

    @DELETE("chargingPile/{pileId}")
    Observable<BaseBean<PileListInfo>> untyingPile(@Path("pileId") Long l);

    @PUT("chargingPile/info")
    Observable<BaseBean<PileListInfo>> updatePile(@Body PileListInfo.ChargingPilesBean chargingPilesBean);
}
```

---

## 3. Data Models (Request & Response)

### The Response Wrapper (`BaseBean<T>`)
Every response is wrapped in a generic [BaseBean](file:///workspace/out-jadx/sources/com/saic/cmp/protocol/base/BaseBean.java#3-50), which typically looks like this in JSON:
```json
{
  "code": 0,          // 0 = SUCCESS, -1 = user does not exist, 10016 = expired
  "message": "...",   // Error or success message
  "data": { ... }     // The actual payload (e.g. ChargingInfo)
}
```

### The Charging Info Response ([ChargingInfo](file:///workspace/out-jadx/sources/com/saic/cmp/entity/ChargingInfo.java#3-139))
If you call `GET https://iov-gateway.mgthai.com/api.tbox/v1/charging/chargingPile/charging/info/{vin}`, the `data` portion of the response will be mapped to the [ChargingInfo](file:///workspace/out-jadx/sources/com/saic/cmp/entity/ChargingInfo.java#3-139) class, which has this structure:

```json
{
  "chargingInfo": {
    "vin": "LSJW...",
    "chargingState": 1,
    "chargingGunState": 1,
    "chargingType": "AC",
    "pileType": 0,
    "realtimePower": 3500,
    "powerLevelPrc": 80,
    "chargingTimeLevelPrc": 100,
    "fuelRange": 350.5,
    "chargingCurrent": 16.0,
    "chargingVoltage": 220.0,
    "startTime": 1690000000000,
    "endTime": 1690005000000
  }
}
```
*(Derived from `com.saic.cmp.entity.ChargingInfo$ChargingInfoBean`)*

### Conclusion
By using JADX, you can easily map out the entire REST API surface of the app, including all the exact URL paths, HTTP methods (GET/POST/PUT/DELETE), path parameters like `{vin}`, and the complete JSON structure for Requests and Responses! Let me know if you'd like me to look into the `iov-tap.mgthai.com` endpoints or any specific APIs.
