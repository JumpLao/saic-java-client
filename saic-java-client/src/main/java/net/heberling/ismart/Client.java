package net.heberling.ismart;

import java.io.IOException;
import java.net.URI;
import java.security.KeyManagementException;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import javax.net.ssl.SSLContext;
import org.apache.hc.client5.http.ClientProtocolException;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.SSLConnectionSocketFactoryBuilder;
import org.apache.hc.client5.http.ssl.TrustAllStrategy;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.ssl.SSLContexts;

public class Client {
  public static String sendRequest(URI endpoint, String request) throws IOException {
    return sendRequest(endpoint, request, "POST", null);
  }

  public static String sendRequest(URI endpoint, String request, String method) throws IOException {
    return sendRequest(endpoint, request, method, null);
  }

  public static String sendRequest(
      URI endpoint, String request, String method, Map<String, String> headers) throws IOException {
    try {
      SSLContext sslcontext =
          SSLContexts.custom().loadTrustMaterial(null, new TrustAllStrategy()).build();
      try (CloseableHttpClient httpclient =
          HttpClients.custom()
              .setConnectionManager(
                  PoolingHttpClientConnectionManagerBuilder.create()
                      .setSSLSocketFactory(
                          SSLConnectionSocketFactoryBuilder.create()
                              .setSslContext(sslcontext)
                              .setTlsVersions(
                                  org.apache.hc.core5.http.ssl.TLS.V_1_3,
                                  org.apache.hc.core5.http.ssl.TLS.V_1_2,
                                  org.apache.hc.core5.http.ssl.TLS.V_1_1,
                                  org.apache.hc.core5.http.ssl.TLS.V_1_0)
                              .build())
                      .build())
              .build()) {
        HttpUriRequestBase httpRequest;
        if ("GET".equalsIgnoreCase(method)) {
          httpRequest = new HttpGet(endpoint);
        } else {
          httpRequest = new HttpPost(endpoint);
          // Request parameters and other properties.
          if (request != null && !request.isEmpty()) {
            httpRequest.setEntity(new StringEntity(request, ContentType.TEXT_HTML));
          }
        }

        if (headers != null) {
          for (Map.Entry<String, String> entry : headers.entrySet()) {
            httpRequest.addHeader(entry.getKey(), entry.getValue());
          }
        }

        // Execute and get the response.
        // Create a custom response handler
        HttpClientResponseHandler<String> responseHandler =
            response -> {
              final int status = response.getCode();
              if (status >= HttpStatus.SC_SUCCESS && status < HttpStatus.SC_REDIRECTION) {
                final HttpEntity entity = response.getEntity();
                try {
                  return entity != null ? EntityUtils.toString(entity) : null;
                } catch (final ParseException ex) {
                  throw new ClientProtocolException(ex);
                }
              } else {
                throw new ClientProtocolException("Unexpected response status: " + status);
              }
            };
        return httpclient.execute(httpRequest, responseHandler);
      }
    } catch (NoSuchAlgorithmException | KeyManagementException | KeyStoreException e) {
      throw new IOException(e);
    }
  }
}
