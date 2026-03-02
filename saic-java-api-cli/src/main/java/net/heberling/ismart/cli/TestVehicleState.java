package net.heberling.ismart.cli;

import static net.heberling.ismart.Client.sendRequest;

import com.owlike.genson.Context;
import com.owlike.genson.Converter;
import com.owlike.genson.Genson;
import com.owlike.genson.GensonBuilder;
import com.owlike.genson.convert.ChainedFactory;
import com.owlike.genson.reflect.TypeUtil;
import com.owlike.genson.stream.ObjectReader;
import com.owlike.genson.stream.ObjectWriter;
import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.net.URI;
import java.security.NoSuchAlgorithmException;
import java.util.Random;
import net.heberling.ismart.asn1.AbstractMessage;
import net.heberling.ismart.asn1.AbstractMessageCoder;
import net.heberling.ismart.asn1.Anonymizer;
import net.heberling.ismart.asn1.v1_1.Message;
import net.heberling.ismart.asn1.v1_1.MessageCoder;
import net.heberling.ismart.asn1.v1_1.entity.MP_UserLoggingInReq;
import net.heberling.ismart.asn1.v1_1.entity.MP_UserLoggingInResp;
import net.heberling.ismart.asn1.v1_1.entity.VinInfo;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusReq;
import net.heberling.ismart.asn1.v2_1.entity.OTA_RVMVehicleStatusResp25857;
import org.bn.annotations.ASN1Enum;
import org.bn.annotations.ASN1Sequence;
import org.bn.coders.IASN1PreparedElement;

public class TestVehicleState {
  public static void main(String[] args) throws IOException, NoSuchAlgorithmException {
    java.security.Security.setProperty(
        "jdk.tls.disabledAlgorithms",
        "SSLv3, RC4, DES, MD5withRSA, DH keySize < 1024, EC keySize < 224, 3DES_EDE_CBC, anon,"
            + " NULL, include jdk.disabled.namedCurves");

    MessageCoder<MP_UserLoggingInReq> loginRequestMessageCoder =
        new MessageCoder<>(MP_UserLoggingInReq.class);

    MP_UserLoggingInReq applicationData = new MP_UserLoggingInReq();

    applicationData.setPassword(args[1]);

    Message<MP_UserLoggingInReq> loginRequestMessage =
        loginRequestMessageCoder.initializeMessage(
            "0000000000000000000000000000000000000000000000000#".substring(args[0].length())
                + args[0],
            null,
            null,
            "501",
            513, // saic-java-mqtt-gateway uses 513 for login
            1,
            applicationData);

    String loginRequest = loginRequestMessageCoder.encodeRequest(loginRequestMessage);
    System.out.println("Login Request sent...");

    String loginResponse =
        sendRequest(URI.create("https://iov-tap.mgthai.com/TAP.Web/ota.mp"), loginRequest);

    Message<MP_UserLoggingInResp> loginResponseMessage =
        new MessageCoder<>(MP_UserLoggingInResp.class).decodeResponse(loginResponse);

    System.out.println("Login Result: " + loginResponseMessage.getBody().getResult());

    if (loginResponseMessage.getApplicationData() == null
        || loginResponseMessage.getApplicationData().getVinList() == null) {
      System.out.println("No vehicles found or login failed.");
      return;
    }

    for (VinInfo vin : loginResponseMessage.getApplicationData().getVinList()) {
      System.out.println("Testing Vehicle State for VIN: " + vin.getVin());

      // Use 2.1 Coder but with protocol version 513
      net.heberling.ismart.asn1.v2_1.MessageCoder<OTA_RVMVehicleStatusReq>
          vehicleStatusRequestMessageCoder =
              new net.heberling.ismart.asn1.v2_1.MessageCoder<>(OTA_RVMVehicleStatusReq.class);

      OTA_RVMVehicleStatusReq req = new OTA_RVMVehicleStatusReq();
      req.setVehStatusReqType(2); // Ask for vehicle state

      net.heberling.ismart.asn1.v2_1.Message<OTA_RVMVehicleStatusReq> vehicleStatusMessage =
          vehicleStatusRequestMessageCoder.initializeMessage(
              loginResponseMessage.getBody().getUid(),
              loginResponseMessage.getApplicationData().getToken(),
              vin.getVin(),
              "511", // Application ID
              513, // *** 513 Protocol version instead of 25857 ***
              1, // Message ID
              req);

      String vehicleStatusRequestMessage =
          vehicleStatusRequestMessageCoder.encodeRequest(vehicleStatusMessage);

      String vehicleStatusResponse =
          sendRequest(
              URI.create("https://iov-tap.mgthai.com/TAP.Web/ota.mpv20"),
              vehicleStatusRequestMessage);

      // We expect the standard v2_0 OTA_RVMVehicleStatusResp back because of version 513
      net.heberling.ismart.asn1.v2_1.Message<OTA_RVMVehicleStatusResp25857>
          vehicleStatusResponseMessage =
              new net.heberling.ismart.asn1.v2_1.MessageCoder<>(OTA_RVMVehicleStatusResp25857.class)
                  .decodeResponse(vehicleStatusResponse);

      System.out.println(
          "First request returned Result Code: "
              + vehicleStatusResponseMessage.getBody().getResult()
              + " and EventID: "
              + vehicleStatusResponseMessage.getBody().getEventID());

      // we get an eventId back...
      vehicleStatusMessage
          .getBody()
          .setEventID(vehicleStatusResponseMessage.getBody().getEventID());

      int retries = 0;
      // ... use that to request the data again, until we have it
      while (vehicleStatusResponseMessage.getApplicationData() == null && retries < 10) {
        retries++;
        try {
          Thread.sleep(3000);
        } catch (Exception e) {
        }

        System.out.println("Polling vehicle status... attempt " + retries);
        // Regenerate reserved bytes
        System.arraycopy(
            ((new Random(System.currentTimeMillis())).nextLong() + "1111111111111111").getBytes(),
            0,
            vehicleStatusMessage.getReserved(),
            0,
            16);

        vehicleStatusRequestMessage =
            vehicleStatusRequestMessageCoder.encodeRequest(vehicleStatusMessage);

        vehicleStatusResponse =
            sendRequest(
                URI.create("https://iov-tap.mgthai.com/TAP.Web/ota.mpv20"),
                vehicleStatusRequestMessage);

        vehicleStatusResponseMessage =
            new net.heberling.ismart.asn1.v2_1.MessageCoder<>(OTA_RVMVehicleStatusResp25857.class)
                .decodeResponse(vehicleStatusResponse);
      }

      if (vehicleStatusResponseMessage.getApplicationData() != null) {
        System.out.println("SUCCESS! Got Vehicle Status payload.");
        System.out.println(
            toJSON(
                anonymized(
                    new net.heberling.ismart.asn1.v2_1.MessageCoder<>(
                        OTA_RVMVehicleStatusResp25857.class),
                    vehicleStatusResponseMessage)));
      } else {
        System.out.println("Failed to get vehicle status after " + retries + " polling attempts.");
      }
    }
  }

  private static <
          H extends IASN1PreparedElement,
          B extends IASN1PreparedElement,
          E extends IASN1PreparedElement,
          M extends AbstractMessage<H, B, E>>
      M anonymized(AbstractMessageCoder<H, B, E, M> coder, M message) {
    M messageCopy = coder.decodeResponse(coder.encodeRequest(message));
    Anonymizer.anonymize(messageCopy);
    return messageCopy;
  }

  public static <
          H extends IASN1PreparedElement,
          B extends IASN1PreparedElement,
          E extends IASN1PreparedElement,
          M extends AbstractMessage<H, B, E>>
      String toJSON(M message) {
    // TODO: make sure this corresponds to the JER ASN.1 serialisation format
    final ChainedFactory chain =
        new ChainedFactory() {
          @Override
          protected Converter<?> create(Type type, Genson genson, Converter<?> nextConverter) {
            return new Converter<>() {
              @Override
              public void serialize(Object object, ObjectWriter writer, Context ctx)
                  throws Exception {
                if (object != null) {
                  writer.beginNextObjectMetadata();
                  if (object.getClass().isAnnotationPresent(ASN1Enum.class)) {
                    writer.writeMetadata(
                        "ASN1Type", object.getClass().getAnnotation(ASN1Enum.class).name());
                  } else if (object.getClass().isAnnotationPresent(ASN1Sequence.class)) {
                    writer.writeMetadata(
                        "ASN1Type", object.getClass().getAnnotation(ASN1Sequence.class).name());
                  }
                }

                @SuppressWarnings("unchecked")
                Converter<Object> n = (Converter<Object>) nextConverter;
                if (!(writer instanceof UTF8StringObjectWriter)) {
                  writer = new UTF8StringObjectWriter(writer);
                }
                n.serialize(object, writer, ctx);
              }

              @Override
              public Object deserialize(ObjectReader reader, Context ctx) throws Exception {
                return nextConverter.deserialize(reader, ctx);
              }
            };
          }
        };
    chain.withNext(
        new ChainedFactory() {
          @Override
          protected Converter<?> create(Type type, Genson genson, Converter<?> converter) {
            final Class<?> clazz = TypeUtil.getRawClass(type);
            if (clazz.isAnnotationPresent(ASN1Enum.class)) {

              return new Converter<>() {
                @Override
                public void serialize(Object o, ObjectWriter objectWriter, Context context)
                    throws Exception {
                  Method getValue = clazz.getMethod("getValue");
                  Object value = getValue.invoke(o);
                  if (value == null) {
                    objectWriter.writeNull();
                  } else {
                    objectWriter.writeString(String.valueOf(value));
                  }
                }

                @Override
                public Object deserialize(ObjectReader objectReader, Context context)
                    throws Exception {
                  throw new UnsupportedOperationException("not implemented yet");
                }
              };
            } else {

              return converter;
            }
          }
        });
    return new GensonBuilder()
        .useIndentation(true)
        .useRuntimeType(true)
        .exclude("preparedData")
        .withConverterFactory(chain)
        .create()
        .serialize(message);
  }
}
